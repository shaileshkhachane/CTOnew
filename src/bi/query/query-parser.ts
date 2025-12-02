import { OLAPQuery, Filter, OrderBy } from '../olap/types.js';

export interface ParsedQuery {
  type: 'select' | 'aggregate' | 'pivot';
  query: OLAPQuery;
}

export class QueryParser {
  /**
   * Parse SQL-like query string into OLAP query
   * Example: "SELECT region, product_category, SUM(amount), AVG(quantity) FROM sales WHERE region = 'North' GROUP BY region, product_category ORDER BY SUM(amount) DESC"
   */
  parseSQL(sql: string, cubeName: string): OLAPQuery {
    const query: OLAPQuery = {
      cube: cubeName,
      dimensions: [],
      measures: [],
      filters: [],
      orderBy: [],
    };

    // Extract SELECT clause
    const selectMatch = sql.match(/SELECT\s+(.+?)\s+FROM/i);
    if (selectMatch) {
      const fields = selectMatch[1].split(',').map(f => f.trim());
      for (const field of fields) {
        if (this.isAggregateFunction(field)) {
          query.measures.push(this.parseAggregateFunction(field));
        } else {
          query.dimensions.push(field);
        }
      }
    }

    // Extract WHERE clause
    const whereMatch = sql.match(/WHERE\s+(.+?)(?:\s+GROUP BY|\s+ORDER BY|\s+LIMIT|$)/i);
    if (whereMatch) {
      query.filters = this.parseWhereClause(whereMatch[1]);
    }

    // Extract GROUP BY clause
    const groupByMatch = sql.match(/GROUP BY\s+(.+?)(?:\s+ORDER BY|\s+LIMIT|$)/i);
    if (groupByMatch) {
      query.dimensions = groupByMatch[1].split(',').map(d => d.trim());
    }

    // Extract ORDER BY clause
    const orderByMatch = sql.match(/ORDER BY\s+(.+?)(?:\s+LIMIT|$)/i);
    if (orderByMatch) {
      query.orderBy = this.parseOrderByClause(orderByMatch[1]);
    }

    // Extract LIMIT clause
    const limitMatch = sql.match(/LIMIT\s+(\d+)(?:\s+OFFSET\s+(\d+))?/i);
    if (limitMatch) {
      query.limit = parseInt(limitMatch[1]);
      if (limitMatch[2]) {
        query.offset = parseInt(limitMatch[2]);
      }
    }

    return query;
  }

  /**
   * Parse JSON-based query
   */
  parseJSON(json: string | object): OLAPQuery {
    const obj = typeof json === 'string' ? JSON.parse(json) : json;
    
    const query: OLAPQuery = {
      cube: obj.cube,
      dimensions: obj.dimensions || [],
      measures: obj.measures || [],
      filters: obj.filters || [],
      orderBy: obj.orderBy || [],
      limit: obj.limit,
      offset: obj.offset,
      timeRange: obj.timeRange,
    };

    return query;
  }

  /**
   * Parse MDX-like query (simplified version)
   * Example: "SELECT {[Measures].[Amount], [Measures].[Quantity]} ON COLUMNS, {[Region].[All]} ON ROWS FROM [Sales] WHERE [Product].[Category] = 'Electronics'"
   */
  parseMDX(mdx: string): OLAPQuery {
    const query: OLAPQuery = {
      cube: '',
      dimensions: [],
      measures: [],
      filters: [],
    };

    // Extract cube name
    const fromMatch = mdx.match(/FROM\s+\[([^\]]+)\]/i);
    if (fromMatch) {
      query.cube = fromMatch[1];
    }

    // Extract measures (COLUMNS)
    const columnsMatch = mdx.match(/\{(.+?)\}\s+ON\s+COLUMNS/i);
    if (columnsMatch) {
      const measures = columnsMatch[1].match(/\[Measures\]\.\[([^\]]+)\]/g);
      if (measures) {
        query.measures = measures.map(m => m.match(/\[([^\]]+)\]$/)?.[1] || '');
      }
    }

    // Extract dimensions (ROWS)
    const rowsMatch = mdx.match(/\{(.+?)\}\s+ON\s+ROWS/i);
    if (rowsMatch) {
      const dimensions = rowsMatch[1].match(/\[([^\]]+)\]\.\[([^\]]+)\]/g);
      if (dimensions) {
        query.dimensions = dimensions.map(d => {
          const parts = d.match(/\[([^\]]+)\]/g);
          return parts?.[0].replace(/\[|\]/g, '') || '';
        });
      }
    }

    // Extract WHERE clause
    const whereMatch = mdx.match(/WHERE\s+(.+)$/i);
    if (whereMatch) {
      query.filters = this.parseMDXWhere(whereMatch[1]);
    }

    return query;
  }

  private isAggregateFunction(field: string): boolean {
    return /^(SUM|AVG|COUNT|MIN|MAX|DISTINCT_COUNT)\s*\(/i.test(field);
  }

  private parseAggregateFunction(field: string): string {
    const match = field.match(/^(SUM|AVG|COUNT|MIN|MAX|DISTINCT_COUNT)\s*\(([^)]+)\)/i);
    if (match) {
      return match[2].trim();
    }
    return field;
  }

  private parseWhereClause(where: string): Filter[] {
    const filters: Filter[] = [];
    
    // Split by AND (simplified, doesn't handle OR or nested conditions)
    const conditions = where.split(/\s+AND\s+/i);
    
    for (const condition of conditions) {
      const eqMatch = condition.match(/(\w+)\s*=\s*'([^']+)'/);
      const neMatch = condition.match(/(\w+)\s*!=\s*'([^']+)'/);
      const gtMatch = condition.match(/(\w+)\s*>\s*(\d+)/);
      const gteMatch = condition.match(/(\w+)\s*>=\s*(\d+)/);
      const ltMatch = condition.match(/(\w+)\s*<\s*(\d+)/);
      const lteMatch = condition.match(/(\w+)\s*<=\s*(\d+)/);
      const inMatch = condition.match(/(\w+)\s+IN\s*\(([^)]+)\)/i);
      const betweenMatch = condition.match(/(\w+)\s+BETWEEN\s+(\d+)\s+AND\s+(\d+)/i);

      if (eqMatch) {
        filters.push({ field: eqMatch[1], operator: 'eq', value: eqMatch[2] });
      } else if (neMatch) {
        filters.push({ field: neMatch[1], operator: 'ne', value: neMatch[2] });
      } else if (gtMatch) {
        filters.push({ field: gtMatch[1], operator: 'gt', value: parseFloat(gtMatch[2]) });
      } else if (gteMatch) {
        filters.push({ field: gteMatch[1], operator: 'gte', value: parseFloat(gteMatch[2]) });
      } else if (ltMatch) {
        filters.push({ field: ltMatch[1], operator: 'lt', value: parseFloat(ltMatch[2]) });
      } else if (lteMatch) {
        filters.push({ field: lteMatch[1], operator: 'lte', value: parseFloat(lteMatch[2]) });
      } else if (inMatch) {
        const values = inMatch[2].split(',').map(v => v.trim().replace(/'/g, ''));
        filters.push({ field: inMatch[1], operator: 'in', value: values });
      } else if (betweenMatch) {
        filters.push({ 
          field: betweenMatch[1], 
          operator: 'between', 
          value: [parseFloat(betweenMatch[2]), parseFloat(betweenMatch[3])] 
        });
      }
    }

    return filters;
  }

  private parseOrderByClause(orderBy: string): OrderBy[] {
    const orders: OrderBy[] = [];
    const fields = orderBy.split(',').map(f => f.trim());
    
    for (const field of fields) {
      const match = field.match(/(.+?)\s+(ASC|DESC)/i);
      if (match) {
        orders.push({
          field: match[1].trim(),
          direction: match[2].toLowerCase() as 'asc' | 'desc',
        });
      } else {
        orders.push({
          field: field.trim(),
          direction: 'asc',
        });
      }
    }

    return orders;
  }

  private parseMDXWhere(where: string): Filter[] {
    const filters: Filter[] = [];
    
    // Simple MDX WHERE parser
    const match = where.match(/\[([^\]]+)\]\.\[([^\]]+)\]\s*=\s*'([^']+)'/);
    if (match) {
      filters.push({
        field: match[1],
        operator: 'eq',
        value: match[3],
      });
    }

    return filters;
  }

  /**
   * Build SQL from OLAP query
   */
  buildSQL(query: OLAPQuery): string {
    let sql = 'SELECT ';

    // Add dimensions and measures
    const fields: string[] = [];
    fields.push(...query.dimensions);
    fields.push(...query.measures.map(m => `SUM(${m}) as ${m}`));
    sql += fields.join(', ');

    sql += ` FROM ${query.cube}`;

    // Add WHERE clause
    if (query.filters && query.filters.length > 0) {
      sql += ' WHERE ' + query.filters.map(f => {
        switch (f.operator) {
          case 'eq': return `${f.field} = '${f.value}'`;
          case 'ne': return `${f.field} != '${f.value}'`;
          case 'gt': return `${f.field} > ${f.value}`;
          case 'gte': return `${f.field} >= ${f.value}`;
          case 'lt': return `${f.field} < ${f.value}`;
          case 'lte': return `${f.field} <= ${f.value}`;
          case 'in': return `${f.field} IN (${f.value.map((v: any) => `'${v}'`).join(', ')})`;
          case 'between': return `${f.field} BETWEEN ${f.value[0]} AND ${f.value[1]}`;
          default: return '';
        }
      }).join(' AND ');
    }

    // Add GROUP BY clause
    if (query.dimensions.length > 0) {
      sql += ' GROUP BY ' + query.dimensions.join(', ');
    }

    // Add ORDER BY clause
    if (query.orderBy && query.orderBy.length > 0) {
      sql += ' ORDER BY ' + query.orderBy.map(o => `${o.field} ${o.direction.toUpperCase()}`).join(', ');
    }

    // Add LIMIT clause
    if (query.limit) {
      sql += ` LIMIT ${query.limit}`;
      if (query.offset) {
        sql += ` OFFSET ${query.offset}`;
      }
    }

    return sql;
  }
}
