// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"context"
	"strings"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// Graph declarations for GRAPH_TABLE queries.
//
// Durable CREATE PROPERTY GRAPH is not implemented yet. Until it is, a caller
// that embeds the server, such as an SQL integration test, installs an
// immutable declaration for one account and database. The planner reads it at
// the point where a persistent catalog resolver will later serve the same
// consumer, and binds it to the visible base tables on every statement.

type graphDeclarationKey struct {
	account        uint32
	database, name string
}

var graphDeclarations = struct {
	sync.RWMutex
	byKey map[graphDeclarationKey]*tree.CreatePropertyGraph
}{byKey: make(map[graphDeclarationKey]*tree.CreatePropertyGraph)}

func newGraphDeclarationKey(account uint32, database, name string) graphDeclarationKey {
	return graphDeclarationKey{account: account, database: strings.ToLower(database), name: strings.ToLower(name)}
}

// RegisterGraphDeclaration parses a CREATE PROPERTY GRAPH statement and makes
// it visible to GRAPH_TABLE queries in the given account and database. The
// returned function removes the declaration. Registering a name that is
// already registered in the same scope is an error.
func RegisterGraphDeclaration(ctx context.Context, account uint32, database, sql string) (func(), error) {
	if database == "" {
		return nil, moerr.NewNoDB(ctx)
	}
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, sql, 1)
	if err != nil {
		return nil, err
	}
	decl, ok := stmt.(*tree.CreatePropertyGraph)
	if !ok {
		stmt.Free()
		return nil, moerr.NewInvalidInputf(ctx, "expected CREATE PROPERTY GRAPH, got %s", stmt.GetStatementType())
	}
	key := newGraphDeclarationKey(account, database, string(decl.Name))
	graphDeclarations.Lock()
	defer graphDeclarations.Unlock()
	if _, exists := graphDeclarations.byKey[key]; exists {
		return nil, moerr.NewInvalidInputf(ctx, "property graph %s already exists in %s", decl.Name, database)
	}
	graphDeclarations.byKey[key] = decl
	return func() {
		graphDeclarations.Lock()
		defer graphDeclarations.Unlock()
		if graphDeclarations.byKey[key] == decl {
			delete(graphDeclarations.byKey, key)
		}
	}, nil
}

func lookupGraphDeclaration(account uint32, database, name string) *tree.CreatePropertyGraph {
	graphDeclarations.RLock()
	defer graphDeclarations.RUnlock()
	return graphDeclarations.byKey[newGraphDeclarationKey(account, database, name)]
}
