// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package function

import (
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func BenchmarkStringInSeven(b *testing.B) {
	// Seven of the 25 equally frequent country codes match.
	members := []string{"13", "31", "23", "29", "30", "18", "17"}
	benchmarkStringIn(b, types.T_varchar.ToType(), members, 8192, func(i int) (string, bool) {
		return fmt.Sprint(10 + i%25), false
	})
}

// Measure a bound expression across batches, after the first call has built the set.
func benchmarkStringIn(b *testing.B, typ types.Type, members []string, rows int, probe func(int) (string, bool)) {
	proc := testutil.NewProcess(b)
	mp := proc.Mp()
	list := vector.NewVec(typ, mp)
	defer list.Free(mp)
	input := vector.NewVec(typ, mp)
	defer input.Free(mp)
	for _, key := range members {
		require.NoError(b, vector.AppendBytes(list, []byte(key), false, mp))
	}
	for i := range rows {
		value, null := probe(i)
		require.NoError(b, vector.AppendBytes(input, []byte(value), null, mp))
	}

	resolved, err := GetFunctionByName(proc.Ctx, "in", []types.Type{typ, typ})
	require.NoError(b, err)
	ov, err := GetFunctionById(proc.Ctx, resolved.GetEncodedOverloadID())
	require.NoError(b, err)
	fn, _, free, _ := ov.GetExecuteMethod()
	if free != nil {
		defer func() { require.NoError(b, free()) }()
	}
	params := []*vector.Vector{input, list}
	out := vector.NewFunctionResultWrapper(types.T_bool.ToType(), mp)
	defer out.Free()
	require.NoError(b, out.PreExtendAndReset(rows))
	require.NoError(b, fn(params, out, proc, rows))
	values := vector.MustFixedColWithTypeCheck[bool](out.GetResultVector())
	ref := newOpOperatorStrIn()
	ref.init(input, list)
	for i := range rows {
		value, null := probe(i)
		if out.GetResultVector().IsNull(uint64(i)) != null || (!null && values[i] != ref.containsKey([]byte(value))) {
			b.Fatalf("unexpected result at row %d for %q", i, value)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := out.PreExtendAndReset(rows); err != nil {
			b.Fatal(err)
		}
		if err := fn(params, out, proc, rows); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
}
