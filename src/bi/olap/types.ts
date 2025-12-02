// OLAP Types and Interfaces

export type AggregationType = 'sum' | 'avg' | 'count' | 'min' | 'max' | 'distinct_count';
export type DataType = 'string' | 'number' | 'date' | 'boolean';

export interface Dimension {
  name: string;
  field: string;
  dataType: DataType;
  hierarchy?: string[];
  sortOrder?: 'asc' | 'desc';
}

export interface Measure {
  name: string;
  field: string;
  aggregation: AggregationType;
  format?: string;
  calculated?: boolean;
  formula?: string;
}

export interface CubeSchema {
  name: string;
  factTable: string;
  dimensions: Dimension[];
  measures: Measure[];
  joins?: CubeJoin[];
  timeGrain?: 'day' | 'week' | 'month' | 'quarter' | 'year';
}

export interface CubeJoin {
  dimension: string;
  table: string;
  leftKey: string;
  rightKey: string;
  type: 'inner' | 'left' | 'right' | 'outer';
}

export interface OLAPQuery {
  cube: string;
  dimensions: string[];
  measures: string[];
  filters?: Filter[];
  orderBy?: OrderBy[];
  limit?: number;
  offset?: number;
  timeRange?: TimeRange;
}

export interface Filter {
  field: string;
  operator: 'eq' | 'ne' | 'gt' | 'gte' | 'lt' | 'lte' | 'in' | 'not_in' | 'like' | 'between';
  value: any;
}

export interface OrderBy {
  field: string;
  direction: 'asc' | 'desc';
}

export interface TimeRange {
  field: string;
  start?: Date;
  end?: Date;
  period?: 'today' | 'yesterday' | 'last_7_days' | 'last_30_days' | 'this_month' | 'last_month' | 'this_year' | 'last_year';
}

export interface QueryResult {
  data: Record<string, any>[];
  dimensions: string[];
  measures: string[];
  totalRows: number;
  executionTime: number;
  cached: boolean;
}

export interface DrillOperation {
  type: 'drill_down' | 'drill_up' | 'drill_through';
  dimension: string;
  level?: number;
  filters?: Filter[];
}

export interface PivotConfig {
  rows: string[];
  columns: string[];
  values: string[];
  aggregation?: AggregationType;
}

export interface AggregatedData {
  dimensions: Record<string, any>;
  measures: Record<string, number>;
  rowCount: number;
}
