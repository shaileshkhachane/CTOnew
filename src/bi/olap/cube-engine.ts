import { CubeSchema, OLAPQuery, QueryResult, AggregatedData, Filter, AggregationType } from './types.js';

export class CubeEngine {
  private cubes: Map<string, CubeSchema> = new Map();
  private data: Map<string, Record<string, any>[]> = new Map();
  private aggregates: Map<string, Map<string, AggregatedData>> = new Map();

  registerCube(schema: CubeSchema): void {
    this.cubes.set(schema.name, schema);
    this.aggregates.set(schema.name, new Map());
    console.log(`[CubeEngine] Registered cube: ${schema.name}`);
  }

  loadData(cubeName: string, data: Record<string, any>[]): void {
    if (!this.cubes.has(cubeName)) {
      throw new Error(`Cube ${cubeName} not registered`);
    }
    this.data.set(cubeName, data);
    this.precomputeAggregates(cubeName);
    console.log(`[CubeEngine] Loaded ${data.length} rows for cube: ${cubeName}`);
  }

  private precomputeAggregates(cubeName: string): void {
    const cube = this.cubes.get(cubeName);
    const data = this.data.get(cubeName);
    if (!cube || !data) return;

    const aggregateMap = this.aggregates.get(cubeName)!;
    aggregateMap.clear();

    // Pre-compute aggregates for common dimension combinations
    const dimensionCombinations = this.generateDimensionCombinations(cube.dimensions.map(d => d.name));
    
    for (const dimCombo of dimensionCombinations) {
      if (dimCombo.length === 0) continue;
      const groups = this.groupBy(data, dimCombo);
      
      for (const [key, rows] of Object.entries(groups)) {
        const aggregated = this.computeMeasures(rows, cube.measures);
        aggregateMap.set(`${dimCombo.join('|')}:${key}`, {
          dimensions: this.extractDimensions(rows[0], dimCombo),
          measures: aggregated,
          rowCount: rows.length,
        });
      }
    }

    console.log(`[CubeEngine] Pre-computed ${aggregateMap.size} aggregates for cube: ${cubeName}`);
  }

  private generateDimensionCombinations(dimensions: string[]): string[][] {
    const combos: string[][] = [[]];
    
    // Generate all combinations up to 3 dimensions (to limit memory)
    for (let i = 0; i < dimensions.length && i < 3; i++) {
      const newCombos: string[][] = [];
      for (const combo of combos) {
        for (const dim of dimensions) {
          if (!combo.includes(dim)) {
            newCombos.push([...combo, dim]);
          }
        }
      }
      combos.push(...newCombos);
    }
    
    return combos;
  }

  async query(query: OLAPQuery): Promise<QueryResult> {
    const startTime = Date.now();
    const cube = this.cubes.get(query.cube);
    
    if (!cube) {
      throw new Error(`Cube ${query.cube} not found`);
    }

    let data = this.data.get(query.cube) || [];

    // Apply filters
    if (query.filters && query.filters.length > 0) {
      data = this.applyFilters(data, query.filters);
    }

    // Apply time range
    if (query.timeRange) {
      data = this.applyTimeRange(data, query.timeRange);
    }

    // Check if we can use pre-computed aggregates
    const aggregateKey = query.dimensions.sort().join('|');
    const aggregateMap = this.aggregates.get(query.cube);
    let useAggregates = false;

    if (aggregateMap && query.dimensions.length > 0 && query.filters?.length === 0) {
      useAggregates = true;
    }

    let result: Record<string, any>[];

    if (useAggregates && aggregateMap) {
      // Use pre-computed aggregates
      result = Array.from(aggregateMap.values())
        .filter(agg => {
          const aggDims = Object.keys(agg.dimensions).sort().join('|');
          return aggDims === aggregateKey;
        })
        .map(agg => ({
          ...agg.dimensions,
          ...agg.measures,
        }));
    } else {
      // Compute on the fly
      if (query.dimensions.length > 0) {
        const groups = this.groupBy(data, query.dimensions);
        result = Object.entries(groups).map(([_, rows]) => {
          const dimensions = this.extractDimensions(rows[0], query.dimensions);
          const measures = this.computeMeasures(rows, cube.measures.filter(m => query.measures.includes(m.name)));
          return { ...dimensions, ...measures };
        });
      } else {
        // No grouping, just aggregate all data
        const measures = this.computeMeasures(data, cube.measures.filter(m => query.measures.includes(m.name)));
        result = [measures];
      }
    }

    // Apply ordering
    if (query.orderBy && query.orderBy.length > 0) {
      result = this.sortResults(result, query.orderBy);
    }

    // Apply pagination
    const totalRows = result.length;
    if (query.limit !== undefined) {
      const offset = query.offset || 0;
      result = result.slice(offset, offset + query.limit);
    }

    const executionTime = Date.now() - startTime;

    return {
      data: result,
      dimensions: query.dimensions,
      measures: query.measures,
      totalRows,
      executionTime,
      cached: useAggregates,
    };
  }

  private applyFilters(data: Record<string, any>[], filters: Filter[]): Record<string, any>[] {
    return data.filter(row => {
      return filters.every(filter => {
        const value = row[filter.field];
        
        switch (filter.operator) {
          case 'eq':
            return value === filter.value;
          case 'ne':
            return value !== filter.value;
          case 'gt':
            return value > filter.value;
          case 'gte':
            return value >= filter.value;
          case 'lt':
            return value < filter.value;
          case 'lte':
            return value <= filter.value;
          case 'in':
            return Array.isArray(filter.value) && filter.value.includes(value);
          case 'not_in':
            return Array.isArray(filter.value) && !filter.value.includes(value);
          case 'like':
            return typeof value === 'string' && value.includes(filter.value);
          case 'between':
            return Array.isArray(filter.value) && value >= filter.value[0] && value <= filter.value[1];
          default:
            return true;
        }
      });
    });
  }

  private applyTimeRange(data: Record<string, any>[], timeRange: any): Record<string, any>[] {
    const now = new Date();
    let start: Date | undefined;
    let end: Date | undefined;

    if (timeRange.start && timeRange.end) {
      start = new Date(timeRange.start);
      end = new Date(timeRange.end);
    } else if (timeRange.period) {
      switch (timeRange.period) {
        case 'today':
          start = new Date(now.getFullYear(), now.getMonth(), now.getDate());
          end = now;
          break;
        case 'yesterday':
          start = new Date(now.getFullYear(), now.getMonth(), now.getDate() - 1);
          end = new Date(now.getFullYear(), now.getMonth(), now.getDate());
          break;
        case 'last_7_days':
          start = new Date(now.getTime() - 7 * 24 * 60 * 60 * 1000);
          end = now;
          break;
        case 'last_30_days':
          start = new Date(now.getTime() - 30 * 24 * 60 * 60 * 1000);
          end = now;
          break;
        case 'this_month':
          start = new Date(now.getFullYear(), now.getMonth(), 1);
          end = now;
          break;
        case 'last_month':
          start = new Date(now.getFullYear(), now.getMonth() - 1, 1);
          end = new Date(now.getFullYear(), now.getMonth(), 0);
          break;
        case 'this_year':
          start = new Date(now.getFullYear(), 0, 1);
          end = now;
          break;
        case 'last_year':
          start = new Date(now.getFullYear() - 1, 0, 1);
          end = new Date(now.getFullYear() - 1, 11, 31);
          break;
      }
    }

    if (start && end) {
      return data.filter(row => {
        const dateValue = new Date(row[timeRange.field]);
        return dateValue >= start! && dateValue <= end!;
      });
    }

    return data;
  }

  private groupBy(data: Record<string, any>[], dimensions: string[]): Record<string, Record<string, any>[]> {
    const groups: Record<string, Record<string, any>[]> = {};

    for (const row of data) {
      const key = dimensions.map(dim => String(row[dim] ?? 'null')).join('|');
      if (!groups[key]) {
        groups[key] = [];
      }
      groups[key].push(row);
    }

    return groups;
  }

  private extractDimensions(row: Record<string, any>, dimensions: string[]): Record<string, any> {
    const result: Record<string, any> = {};
    for (const dim of dimensions) {
      result[dim] = row[dim];
    }
    return result;
  }

  private computeMeasures(rows: Record<string, any>[], measures: any[]): Record<string, number> {
    const result: Record<string, number> = {};

    for (const measure of measures) {
      result[measure.name] = this.aggregate(rows, measure.field, measure.aggregation);
    }

    return result;
  }

  private aggregate(rows: Record<string, any>[], field: string, aggregation: AggregationType): number {
    switch (aggregation) {
      case 'sum':
        return rows.reduce((sum, row) => sum + (Number(row[field]) || 0), 0);
      case 'avg':
        const sum = rows.reduce((sum, row) => sum + (Number(row[field]) || 0), 0);
        return rows.length > 0 ? sum / rows.length : 0;
      case 'count':
        return rows.length;
      case 'min':
        return rows.length > 0 ? Math.min(...rows.map(row => Number(row[field]) || 0)) : 0;
      case 'max':
        return rows.length > 0 ? Math.max(...rows.map(row => Number(row[field]) || 0)) : 0;
      case 'distinct_count':
        return new Set(rows.map(row => row[field])).size;
      default:
        return 0;
    }
  }

  private sortResults(data: Record<string, any>[], orderBy: any[]): Record<string, any>[] {
    return data.sort((a, b) => {
      for (const order of orderBy) {
        const aVal = a[order.field];
        const bVal = b[order.field];
        
        if (aVal < bVal) return order.direction === 'asc' ? -1 : 1;
        if (aVal > bVal) return order.direction === 'asc' ? 1 : -1;
      }
      return 0;
    });
  }

  getCube(name: string): CubeSchema | undefined {
    return this.cubes.get(name);
  }

  listCubes(): string[] {
    return Array.from(this.cubes.keys());
  }

  clearCache(cubeName?: string): void {
    if (cubeName) {
      const aggMap = this.aggregates.get(cubeName);
      if (aggMap) {
        aggMap.clear();
        console.log(`[CubeEngine] Cleared cache for cube: ${cubeName}`);
      }
    } else {
      for (const aggMap of this.aggregates.values()) {
        aggMap.clear();
      }
      console.log(`[CubeEngine] Cleared all caches`);
    }
  }
}
