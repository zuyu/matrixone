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
	"maps"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

const (
	graphTableArgument uint8 = iota + 1
	graphOtherElement
)

// reserveCandidate makes a property available before the generated FROM is
// built. Binding the unchanged name later decides whether the slot is used.
func (v graphSlotValues) reserveCandidate(n *tree.UnresolvedName, inTableFn bool) error {
	variable := graphVariableName(n)
	domain := v.planner.domains[variable]
	if domain == nil || domain.repeated {
		return nil
	}
	property := strings.ToLower(n.ColName())
	if _, known, err := domain.propertyType(v.ctx, property); err != nil || !known {
		return err
	}
	v.plan.reserveSlot(graphSlotKey{kind: graphSlotValue, variable: variable, property: property})
	if inTableFn {
		n.GraphRestriction = graphTableArgument
	} else if v.restricted && variable != v.local {
		n.GraphRestriction = graphOtherElement
	}
	return nil
}

func (plan *graphExprPlan) registerGraphScope(builder *QueryBuilder, clause *tree.SelectClause) {
	if plan.domains == nil {
		return
	}
	if builder.graphScopes == nil {
		builder.graphScopes = make(map[*tree.SelectClause]*graphExprPlan)
	}
	builder.graphScopes[clause] = plan
}

// installGraphScope exposes each variable as a qualified view of the same
// derived table. Keep these bindings out of star expansion, USING and
// unqualified lookup. Only the name and property index differ.
func (plan *graphExprPlan) installGraphScope(ctx *BindContext) error {
	if len(ctx.bindings) != 1 || ctx.bindings[0].table != plan.alias {
		return moerr.NewInternalError(ctx.builder.GetContext(), "unexpected GRAPH_TABLE scope input")
	}
	input := ctx.bindings[0]
	ctx.graphVars = make(map[string]*Binding, len(plan.domains))
	for name, domain := range plan.domains {
		b := *input
		b.table, b.graph = name, domain
		b.colIdByName = make(map[string]int32)
		ctx.graphVars[name] = &b
	}
	for _, slot := range plan.slots {
		if slot.key.kind == graphSlotValue {
			ctx.graphVars[slot.key.variable].colIdByName[slot.key.property] = input.FindColumn(slot.name)
		}
	}
	plan.installed++
	return nil
}

// Only a property absent from the domain can resolve farther out. An inner
// GRAPH_TABLE can reference a property that the outer walk did not visit.
func (b *Binding) checkGraphReference(ctx context.Context, n *tree.UnresolvedName, pos int32) error {
	if pos == NotFound {
		if _, known, err := b.graph.propertyType(ctx, n.ColName()); err != nil || !known {
			return err
		}
		if b.graph.repeated {
			return graphRepeatedVariableError(ctx, b.table)
		}
		return moerr.NewNotSupportedf(ctx, "GRAPH_TABLE property %s is not readable from a nested GRAPH_TABLE", tree.String(n, dialect.MYSQL))
	}
	switch n.GraphRestriction {
	case graphTableArgument:
		return graphTableArgumentError(ctx, n)
	case graphOtherElement:
		return graphOtherElementError(ctx, b.table)
	}
	return nil
}

// graphPropertyOwners lists the graph variables that have a property, sorted.
func (bc *BindContext) graphPropertyOwners(ctx context.Context, property string) ([]string, error) {
	var owners []string
	for _, name := range slices.Sorted(maps.Keys(bc.graphVars)) {
		_, known, err := bc.graphVars[name].graph.propertyType(ctx, property)
		if err != nil {
			return nil, err
		}
		if known {
			owners = append(owners, name)
		}
	}
	return owners, nil
}

// checkUnqualifiedGraphProperty rejects a name without a qualifier that a
// subquery leaves unresolved and that names a graph property. Looking farther
// out would read an outer table where SQL reads the nearer element.
func (bc *BindContext) checkUnqualifiedGraphProperty(ctx context.Context, n *tree.UnresolvedName) error {
	owners, err := bc.graphPropertyOwners(ctx, n.ColName())
	if err != nil || len(owners) == 0 {
		return err
	}
	return graphUnqualifiedPropertyError(ctx, n, owners)
}

func graphUnqualifiedPropertyError(ctx context.Context, n *tree.UnresolvedName, owners []string) error {
	column, variables := tree.String(n, dialect.MYSQL), "variable "
	if len(owners) > 1 {
		variables = "variables "
	}
	return moerr.NewNotSupportedf(ctx, "unqualified column %s in a GRAPH_TABLE subquery is a property of graph %s; write %s.%s or qualify the outer table",
		column, variables+strings.Join(owners, ", "), owners[0], column)
}

func graphTableArgumentError(ctx context.Context, e tree.NodeFormatter) error {
	return moerr.NewNotSupportedf(ctx, "GRAPH_TABLE value %s in the arguments of a table function", tree.String(e, dialect.MYSQL))
}

func graphOtherElementError(ctx context.Context, name string) error {
	return moerr.NewNotSupportedf(ctx, "GRAPH_TABLE element predicate referencing another element's variable %s", name)
}

func graphUnknownPropertyError(ctx context.Context, n *tree.UnresolvedName) error {
	return moerr.NewInvalidInputf(ctx, "unknown graph property %s", tree.String(n, dialect.MYSQL))
}
