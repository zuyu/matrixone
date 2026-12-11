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

package sqlintegration

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"strconv"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

// A join's build keys may filter a scan that sits below another join on the
// probe side (TPC-H Q10's customer is joined with nation before orders). The
// fact rows the filter rejects at the scan are rows the upper join drops
// anyway: the result must equal the one computed without runtime filters.
func TestLocalDomainFiltersProbeBelowJoin(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		// The hints are session variables: keep one connection.
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		const (
			schema    = "local_domain_deep_probe"
			factRows  = 400000
			buildKeys = 40000
		)
		_, err = conn.ExecContext(ctx, "drop database if exists "+schema)
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+schema)
		for _, statement := range []string{
			"create database " + schema,
			"use " + schema,
			"create table fact(id bigint primary key, k bigint not null, d int not null, v int not null)",
			"create table dim(d int primary key, name varchar(20) not null)",
			"create table build(k bigint primary key, w int not null)",
			fmt.Sprintf("insert into fact select result, result, result%%25, result%%7 from generate_series(1,%d) g", factRows),
			"insert into dim select result-1, concat('d', result-1) from generate_series(1,25) g",
			// Every tenth fact key: more keys than an exact IN filter may hold,
			// so only the join's build domain can filter the fact scan.
			fmt.Sprintf("insert into build select result*10, result%%3 from generate_series(1,%d) g", buildKeys),
			"select mo_ctl('dn','flush','" + schema + ".fact')",
			"select mo_ctl('dn','flush','" + schema + ".dim')",
			"select mo_ctl('dn','flush','" + schema + ".build')",
		} {
			_, err := conn.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}

		// joinOrdering=1 keeps the written order: fact joins dim first, and
		// that join is the probe side of the join with build.
		const query = "select dim.name, count(*), sum(fact.v), sum(build.w) from fact join dim on fact.d=dim.d " +
			"join build on fact.k=build.k group by dim.name order by dim.name"
		result := func(hints string) []string {
			_, err := conn.ExecContext(ctx, "set session optimizer_hints='"+hints+"'")
			require.NoError(t, err)
			rows, err := conn.QueryContext(ctx, query)
			require.NoError(t, err)
			defer func() { require.NoError(t, rows.Close()) }()
			var out []string
			for rows.Next() {
				var name string
				var count, sumV, sumW int64
				require.NoError(t, rows.Scan(&name, &count, &sumV, &sumW))
				out = append(out, fmt.Sprintf("%s %d %d %d", name, count, sumV, sumW))
			}
			require.NoError(t, rows.Err())
			return out
		}
		// The control runs the same joins with every runtime filter off.
		control := result("joinOrdering=1,runtimeFilter=1")
		// Keys 10, 20, ... hit only the five d values that are multiples of 5.
		require.Len(t, control, 5)
		const hints = "joinOrdering=1"
		require.Equal(t, control, result(hints))

		counter := func(plan, name string) (total int64) {
			for _, m := range regexp.MustCompile(name+`[:=](\d+)`).FindAllStringSubmatch(plan, -1) {
				n, err := strconv.ParseInt(m[1], 10, 64)
				require.NoError(t, err)
				total += n
			}
			return total
		}
		_, err = conn.ExecContext(ctx, "set session optimizer_hints='"+hints+"'")
		require.NoError(t, err)
		plan, err := testutils.QueryTextResult(ctx, conn, "explain phyplan analyze "+query)
		require.NoError(t, err)
		// The build holds a tenth of the fact keys: the filter rejects most
		// fact rows at the scan, below the join with dim.
		rejected := counter(plan.Text, "RuntimeDomainRejectedRows")
		require.Greater(t, rejected, int64(factRows/2), "the fact scan must reject rows\n%s", plan.Text)
	})
}
