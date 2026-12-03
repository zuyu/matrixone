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

package tree

// CreatePropertyGraph is a SQL/PGQ property graph declaration over base tables.
//
// The planner binds a declaration to base-table metadata for GRAPH_TABLE
// queries. Executing it as durable DDL is not supported yet; the statement is
// rejected by the planner when a client submits it.
type CreatePropertyGraph struct {
	statementImpl
	Name     Identifier
	Vertices []GraphTableDeclaration
	Edges    []GraphEdgeDeclaration
}

// GraphTableDeclaration declares one vertex or edge element table.
// Alias and Key are empty when the declaration omits them.
type GraphTableDeclaration struct {
	Table, Alias Identifier
	Key          IdentifierList
	Labels       []GraphLabelDeclaration
}

type GraphLabelDeclaration struct {
	Name       Identifier
	Properties []GraphProperty // nil for NO PROPERTIES
}

// GraphProperty exposes a column. Alias is the written property name in
// "column AS name", which the binder rejects in the supported subset.
type GraphProperty struct{ Column, Alias Identifier }

type GraphEdgeDeclaration struct {
	GraphTableDeclaration
	Source, Destination GraphEndpointDeclaration
}

// GraphEndpointDeclaration pairs edge columns with the referenced vertex key.
type GraphEndpointDeclaration struct {
	Columns, ReferencedKey IdentifierList
	Vertex                 Identifier
}

func (*CreatePropertyGraph) GetStatementType() string { return "Create Property Graph" }
func (*CreatePropertyGraph) GetQueryType() string     { return QueryTypeDDL }
func (*CreatePropertyGraph) StmtKind() StmtKind       { return defaultStatusTyp }

func (d *GraphTableDeclaration) formatTable(ctx *FmtCtx) {
	ctx.WriteIdentifier(d.Table)
	if d.Alias != "" {
		ctx.WriteString(" as ")
		ctx.WriteIdentifier(d.Alias)
	}
	if len(d.Key) > 0 {
		ctx.WriteString(" key (")
		d.Key.Format(ctx)
		ctx.WriteByte(')')
	}
}

func (d *GraphTableDeclaration) formatLabels(ctx *FmtCtx) {
	for _, label := range d.Labels {
		label.Format(ctx)
	}
}

func (d GraphLabelDeclaration) Format(ctx *FmtCtx) {
	ctx.WriteString(" label ")
	ctx.WriteIdentifier(d.Name)
	if len(d.Properties) == 0 {
		ctx.WriteString(" no properties")
		return
	}
	ctx.WriteString(" properties (")
	for i, p := range d.Properties {
		if i > 0 {
			ctx.WriteString(", ")
		}
		ctx.WriteIdentifier(p.Column)
		if p.Alias != "" {
			ctx.WriteString(" as ")
			ctx.WriteIdentifier(p.Alias)
		}
	}
	ctx.WriteByte(')')
}

func (e GraphEndpointDeclaration) Format(ctx *FmtCtx) {
	ctx.WriteString(" key (")
	e.Columns.Format(ctx)
	ctx.WriteString(") references ")
	ctx.WriteIdentifier(e.Vertex)
	ctx.WriteString(" (")
	e.ReferencedKey.Format(ctx)
	ctx.WriteByte(')')
}

func (s *CreatePropertyGraph) Format(ctx *FmtCtx) {
	ctx.WriteString("create property graph ")
	ctx.WriteIdentifier(s.Name)
	ctx.WriteString(" vertex tables (")
	for i := range s.Vertices {
		if i > 0 {
			ctx.WriteString(", ")
		}
		s.Vertices[i].formatTable(ctx)
		s.Vertices[i].formatLabels(ctx)
	}
	ctx.WriteByte(')')
	if len(s.Edges) == 0 {
		return
	}
	ctx.WriteString(" edge tables (")
	for i := range s.Edges {
		if i > 0 {
			ctx.WriteString(", ")
		}
		edge := &s.Edges[i]
		edge.formatTable(ctx)
		ctx.WriteString(" source")
		edge.Source.Format(ctx)
		ctx.WriteString(" destination")
		edge.Destination.Format(ctx)
		edge.formatLabels(ctx)
	}
	ctx.WriteByte(')')
}
