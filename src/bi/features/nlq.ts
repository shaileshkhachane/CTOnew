import { OLAPQuery, Filter } from '../olap/types.js';

/**
 * Natural Language Query Engine
 * Converts natural language questions into OLAP queries
 */
export class NaturalLanguageQuery {
  private cubes: Map<string, any> = new Map();

  registerCube(name: string, schema: any): void {
    this.cubes.set(name.toLowerCase(), schema);
  }

  /**
   * Parse natural language query into OLAP query
   * Examples:
   * - "Show me total sales by region"
   * - "What are the top 10 products by revenue?"
   * - "Sales in North region last month"
   */
  parse(question: string, defaultCube?: string): OLAPQuery {
    const normalized = question.toLowerCase().trim();

    // Detect cube name
    const cube = this.detectCube(normalized) || defaultCube || 'sales';

    // Detect dimensions
    const dimensions = this.detectDimensions(normalized, cube);

    // Detect measures
    const measures = this.detectMeasures(normalized, cube);

    // Detect filters
    const filters = this.detectFilters(normalized, cube);

    // Detect ordering
    const orderBy = this.detectOrderBy(normalized, measures);

    // Detect limit
    const limit = this.detectLimit(normalized);

    // Detect time range
    const timeRange = this.detectTimeRange(normalized);

    return {
      cube,
      dimensions,
      measures,
      filters,
      orderBy,
      limit,
      timeRange,
    };
  }

  private detectCube(text: string): string | null {
    for (const [name] of this.cubes.entries()) {
      if (text.includes(name)) {
        return name;
      }
    }
    return null;
  }

  private detectDimensions(text: string, cube: string): string[] {
    const dimensions: string[] = [];
    const schema = this.cubes.get(cube.toLowerCase());
    
    if (!schema) return dimensions;

    // Common dimension keywords
    const dimensionKeywords = ['by', 'per', 'for each', 'grouped by', 'breakdown by'];
    
    // Check if text contains dimension keywords
    for (const keyword of dimensionKeywords) {
      if (text.includes(keyword)) {
        // Extract dimension after keyword
        const parts = text.split(keyword);
        if (parts.length > 1) {
          const afterKeyword = parts[1].trim();
          
          // Try to match dimension names
          for (const dim of schema.dimensions || []) {
            const dimName = dim.name || dim.field;
            if (afterKeyword.includes(dimName.toLowerCase()) || 
                afterKeyword.includes(dimName.replace('_', ' '))) {
              dimensions.push(dimName);
            }
          }
        }
      }
    }

    // Check for common dimension names directly
    for (const dim of schema.dimensions || []) {
      const dimName = dim.name || dim.field;
      const searchTerms = [
        dimName.toLowerCase(),
        dimName.replace('_', ' '),
        dimName.replace('_', '-'),
      ];
      
      for (const term of searchTerms) {
        if (text.includes(term)) {
          if (!dimensions.includes(dimName)) {
            dimensions.push(dimName);
          }
        }
      }
    }

    return dimensions;
  }

  private detectMeasures(text: string, cube: string): string[] {
    const measures: string[] = [];
    const schema = this.cubes.get(cube.toLowerCase());
    
    if (!schema) return measures;

    // Common measure keywords and their mappings
    const measureKeywords: Record<string, string[]> = {
      'total': ['sum', 'total'],
      'average': ['avg', 'average', 'mean'],
      'count': ['count', 'number of', 'how many'],
      'min': ['minimum', 'min', 'lowest'],
      'max': ['maximum', 'max', 'highest', 'top'],
    };

    // Try to match measure keywords
    for (const [_, keywords] of Object.entries(measureKeywords)) {
      for (const keyword of keywords) {
        if (text.includes(keyword)) {
          // Find measure fields
          for (const measure of schema.measures || []) {
            const measureName = measure.name || measure.field;
            if (text.includes(measureName.toLowerCase()) || 
                text.includes(measureName.replace('_', ' '))) {
              measures.push(measureName);
            }
          }
        }
      }
    }

    // If no measures found, use default measures
    if (measures.length === 0 && schema.measures?.length > 0) {
      measures.push(schema.measures[0].name || schema.measures[0].field);
    }

    return measures;
  }

  private detectFilters(text: string, cube: string): Filter[] {
    const filters: Filter[] = [];
    const schema = this.cubes.get(cube.toLowerCase());
    
    if (!schema) return filters;

    // Common filter patterns
    const patterns = [
      // "in [value]" pattern
      { regex: /in (['"]?)(\w+)\1/gi, operator: 'eq' as const },
      // "equals [value]" pattern
      { regex: /equals? (['"]?)(\w+)\1/gi, operator: 'eq' as const },
      // "is [value]" pattern
      { regex: /is (['"]?)(\w+)\1/gi, operator: 'eq' as const },
      // "greater than [value]" pattern
      { regex: /greater than (\d+)/gi, operator: 'gt' as const },
      // "less than [value]" pattern
      { regex: /less than (\d+)/gi, operator: 'lt' as const },
    ];

    for (const pattern of patterns) {
      const matches = text.matchAll(pattern.regex);
      for (const match of matches) {
        const value = match[2] || match[1];
        
        // Try to match to a dimension
        for (const dim of schema.dimensions || []) {
          const dimName = dim.name || dim.field;
          if (text.includes(dimName.toLowerCase())) {
            filters.push({
              field: dimName,
              operator: pattern.operator,
              value,
            });
            break;
          }
        }
      }
    }

    return filters;
  }

  private detectOrderBy(text: string, measures: string[]): any[] {
    const orderBy: any[] = [];

    // Check for ordering keywords
    if (text.includes('top') || text.includes('highest') || text.includes('descending')) {
      if (measures.length > 0) {
        orderBy.push({ field: measures[0], direction: 'desc' });
      }
    } else if (text.includes('bottom') || text.includes('lowest') || text.includes('ascending')) {
      if (measures.length > 0) {
        orderBy.push({ field: measures[0], direction: 'asc' });
      }
    }

    return orderBy;
  }

  private detectLimit(text: string): number | undefined {
    // Look for numbers followed by "top", "first", "limit"
    const patterns = [
      /top (\d+)/i,
      /first (\d+)/i,
      /limit (\d+)/i,
      /(\d+) (?:top|first)/i,
    ];

    for (const pattern of patterns) {
      const match = text.match(pattern);
      if (match) {
        return parseInt(match[1]);
      }
    }

    return undefined;
  }

  private detectTimeRange(text: string): any {
    const timePatterns: Record<string, any> = {
      'today': { period: 'today' },
      'yesterday': { period: 'yesterday' },
      'last 7 days': { period: 'last_7_days' },
      'last week': { period: 'last_7_days' },
      'last 30 days': { period: 'last_30_days' },
      'last month': { period: 'last_month' },
      'this month': { period: 'this_month' },
      'this year': { period: 'this_year' },
      'last year': { period: 'last_year' },
    };

    for (const [pattern, range] of Object.entries(timePatterns)) {
      if (text.includes(pattern)) {
        return { field: 'sale_date', ...range };
      }
    }

    return undefined;
  }

  /**
   * Generate natural language explanation of a query
   */
  explain(query: OLAPQuery): string {
    let explanation = `This query analyzes the "${query.cube}" cube`;

    if (query.measures.length > 0) {
      explanation += ` to calculate ${query.measures.join(', ')}`;
    }

    if (query.dimensions.length > 0) {
      explanation += ` grouped by ${query.dimensions.join(', ')}`;
    }

    if (query.filters && query.filters.length > 0) {
      explanation += `. Filters: ${query.filters.map(f => `${f.field} ${f.operator} ${f.value}`).join(', ')}`;
    }

    if (query.orderBy && query.orderBy.length > 0) {
      explanation += `. Ordered by ${query.orderBy.map(o => `${o.field} ${o.direction}`).join(', ')}`;
    }

    if (query.limit) {
      explanation += `. Limited to ${query.limit} results`;
    }

    return explanation + '.';
  }

  /**
   * Suggest queries based on cube schema
   */
  suggestQueries(cubeName: string): string[] {
    const schema = this.cubes.get(cubeName.toLowerCase());
    if (!schema) return [];

    const suggestions: string[] = [];
    const measures = schema.measures || [];
    const dimensions = schema.dimensions || [];

    if (measures.length > 0 && dimensions.length > 0) {
      const measure = measures[0].name || measures[0].field;
      const dimension = dimensions[0].name || dimensions[0].field;
      
      suggestions.push(`Show me total ${measure} by ${dimension}`);
      suggestions.push(`What are the top 10 ${dimension}s by ${measure}?`);
      suggestions.push(`${measure} breakdown by ${dimension}`);
      
      if (dimensions.length > 1) {
        const dimension2 = dimensions[1].name || dimensions[1].field;
        suggestions.push(`Compare ${measure} across ${dimension} and ${dimension2}`);
      }
    }

    return suggestions;
  }
}
