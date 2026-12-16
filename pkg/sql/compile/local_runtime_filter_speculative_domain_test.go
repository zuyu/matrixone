// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package compile

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bloomfilter"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// A speculative join-build domain, here TPC-H Q9's shape (120M estimated build
// keys against 150M probe rows), comes first in planner order but is admitted
// after a domain the estimates support, with the memory that one leaves: 32
// MiB less than the cap holds a 16 MiB filter. At run time it also reserves
// after it, so that one keeps its filter when memory is short even if the
// speculative domain's operator starts first.
func TestSpeculativeJoinBuildDomainTakesTheRest(t *testing.T) {
	for _, tc := range []struct {
		name    string
		live    uint64
		refused bool
	}{
		{name: "both fit", live: 1 << 30},
		{name: "live memory holds only the supported domain", live: 40 << 20, refused: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := speculativeDomainQuery()
			q.LocalRuntimeFilterDomains = plan2.LocalRuntimeFilterDomains(q, func(n *plan.Node, _ string) float64 {
				if n.NodeId == 0 {
					return 150e6
				}
				return 250e6
			})
			require.Len(t, q.LocalRuntimeFilterDomains, 2)
			require.Equal(t, int32(2), q.LocalRuntimeFilterDomains[0].SourceScanNodeId)
			require.True(t, plan2.JoinBuildDomainSpeculative(q, q.LocalRuntimeFilterDomains[0]))
			require.False(t, plan2.JoinBuildDomainSpeculative(q, q.LocalRuntimeFilterDomains[1]))

			proc := testutil.NewProcess(t)
			proc.SetMessageBoard(message.NewMessageBoard())
			t.Cleanup(proc.Free)
			generation, err := process.MustNewExecutionResourceBudget(tc.live, tc.live).OpenGeneration(1)
			require.NoError(t, err)
			t.Cleanup(generation.Close)
			require.NoError(t, proc.SetExecutionResourceBudgetForTesting(generation))
			cn := engine.Node{Addr: "local", Mcpu: 1}
			join := func(probeID, joinID int32) (*table_scan.TableScan, *hashbuild.HashBuild, *Scope) {
				scan := table_scan.NewArgument()
				t.Cleanup(scan.Release)
				scan.SetAnalyzeControl(int(probeID), true)
				build := hashbuild.NewArgument()
				t.Cleanup(build.Release)
				build.SetAnalyzeControl(int(joinID), true)
				build.NeedHashMap = true
				build.Conditions = []*plan.Expr{plan2.GetColExpr(plan.Type{Id: int32(types.T_int64)}, 0, 0)}
				s := &Scope{Magic: Remote, NodeInfo: cn, Proc: proc, RootOp: scan, DataSource: &Source{node: q.Nodes[probeID]}}
				s.PreScopes = []*Scope{{Magic: Merge, NodeInfo: cn, Proc: proc, RootOp: build}}
				return scan, build, s
			}
			specScan, specBuild, spec := join(0, 2)
			supportedScan, supportedBuild, supported := join(3, 5)
			root := &Scope{Magic: Merge, NodeInfo: cn, Proc: proc, PreScopes: []*Scope{spec, supported}}
			c := &Compile{addr: "local", cnList: engine.Nodes{cn}, proc: proc, execType: plan2.ExecTypeAP_ONECN}
			t.Cleanup(func() {
				for _, d := range c.localRuntimeDomains {
					d.Close()
				}
			})
			c.bindLocalRuntimeFilterDomains(q, []*Scope{root})

			require.NotNil(t, supportedBuild.LocalDomain)
			require.NotNil(t, specBuild.LocalDomain, "a speculative domain too large for its estimate still runs")
			require.Len(t, specScan.LocalDomainProbes, 1)
			require.Same(t, specBuild.LocalDomain, specScan.LocalDomainProbes[0].Domain)
			require.Len(t, supportedScan.LocalDomainProbes, 1)

			// The worst order: the speculative domain's operator starts first.
			require.NoError(t, specBuild.LocalDomain.PrepareProbe(proc))
			require.NoError(t, supportedBuild.LocalDomain.PrepareProbe(proc))
			require.True(t, supportedBuild.LocalDomain.Enabled(), "the supported domain reserves first")
			supportedBytes, ok := bloomfilter.BlockedFilterBytes(20e6)
			require.True(t, ok)
			require.Equal(t, supportedBytes, supportedBuild.LocalDomain.Snapshot().FilterBytes)
			require.Equal(t, tc.refused, specBuild.LocalDomain.AdmissionRefused())
			require.LessOrEqual(t, generation.Snapshot().PeakUsed, runtimefilter.LocalDomainQueryCap)
			if !tc.refused {
				require.EqualValues(t, 16<<20, specBuild.LocalDomain.Snapshot().FilterBytes)
			}
		})
	}
}

// speculativeDomainQuery joins scan 0 (150M rows) with scan 1 (120M rows) as
// join 2, and scan 3 (100M rows) with scan 4 (20M rows) as join 5; join 6
// joins their outputs on the other column, which no domain sources.
func speculativeDomainQuery() *plan.Query {
	typ := plan.Type{Id: int32(types.T_int64)}
	col := func(rel, pos int32) *plan.Expr { return plan2.GetColExpr(typ, rel, pos) }
	eq := func(leftPos, rightPos int32) *plan.Expr {
		return &plan.Expr{Typ: plan.Type{Id: int32(types.T_bool), NotNullable: true}, Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: "=", Obj: function.EncodeOverloadID(int32(function.EQUAL), 0)},
			Args: []*plan.Expr{col(0, leftPos), col(1, rightPos)},
		}}}
	}
	scan := func(id int32, rows float64) *plan.Node {
		return &plan.Node{NodeId: id, NodeType: plan.Node_TABLE_SCAN, ProjectList: []*plan.Expr{col(0, 0), col(0, 1)},
			TableDef: &plan.TableDef{Cols: []*plan.ColDef{{Name: "key", Typ: typ}, {Name: "other", Typ: typ}}},
			Stats:    &plan.Stats{Outcnt: rows, TableCnt: rows}}
	}
	join := func(id, probe, build int32) *plan.Node {
		return &plan.Node{NodeId: id, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{probe, build},
			OnList: []*plan.Expr{eq(0, 0)}, ProjectList: []*plan.Expr{col(0, 0), col(0, 1)},
			Stats: &plan.Stats{HashmapStats: &plan.HashMapStats{}}}
	}
	top := &plan.Node{NodeId: 6, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{2, 5},
		OnList: []*plan.Expr{eq(1, 1)}, ProjectList: []*plan.Expr{col(0, 0)}}
	return &plan.Query{StmtType: plan.Query_SELECT, Steps: []int32{6}, Nodes: []*plan.Node{
		scan(0, 150e6), scan(1, 120e6), join(2, 0, 1), scan(3, 100e6), scan(4, 20e6), join(5, 3, 4), top}}
}
