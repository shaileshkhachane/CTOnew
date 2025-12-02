export type ChartType = 
  | 'bar' 
  | 'line' 
  | 'pie' 
  | 'scatter' 
  | 'area' 
  | 'heatmap' 
  | 'table' 
  | 'pivot' 
  | 'gauge' 
  | 'treemap'
  | 'funnel';

export type ColorScheme = 'default' | 'blue' | 'green' | 'red' | 'purple' | 'rainbow';

export interface ChartConfig {
  type: ChartType;
  title?: string;
  description?: string;
  xAxis?: AxisConfig;
  yAxis?: AxisConfig;
  legend?: LegendConfig;
  colors?: ColorScheme | string[];
  width?: number;
  height?: number;
  interactive?: boolean;
  drillDown?: DrillDownConfig;
}

export interface AxisConfig {
  label?: string;
  format?: string;
  scale?: 'linear' | 'log' | 'time';
  min?: number;
  max?: number;
}

export interface LegendConfig {
  show: boolean;
  position: 'top' | 'bottom' | 'left' | 'right';
}

export interface DrillDownConfig {
  enabled: boolean;
  dimension?: string;
  level?: number;
}

export interface Dashboard {
  id: string;
  name: string;
  description?: string;
  widgets: Widget[];
  layout: LayoutConfig;
  filters?: GlobalFilter[];
  refreshInterval?: number; // in seconds
  createdAt: Date;
  updatedAt: Date;
  createdBy?: string;
}

export interface Widget {
  id: string;
  type: 'chart' | 'metric' | 'table' | 'text';
  query?: any;
  config: ChartConfig | MetricConfig | TableConfig | TextConfig;
  position: WidgetPosition;
}

export interface WidgetPosition {
  x: number;
  y: number;
  width: number;
  height: number;
}

export interface MetricConfig {
  title: string;
  value: number | string;
  format?: string;
  comparison?: {
    value: number;
    label: string;
    trend: 'up' | 'down' | 'neutral';
  };
  thresholds?: {
    warning: number;
    critical: number;
  };
}

export interface TableConfig {
  columns: ColumnConfig[];
  sortable?: boolean;
  filterable?: boolean;
  paginated?: boolean;
  pageSize?: number;
}

export interface ColumnConfig {
  field: string;
  header: string;
  format?: string;
  width?: number;
  sortable?: boolean;
  filterable?: boolean;
}

export interface TextConfig {
  content: string;
  markdown?: boolean;
  fontSize?: number;
  alignment?: 'left' | 'center' | 'right';
}

export interface LayoutConfig {
  type: 'grid' | 'free';
  columns?: number;
  gap?: number;
}

export interface GlobalFilter {
  field: string;
  label: string;
  type: 'select' | 'date' | 'text' | 'range';
  values?: any[];
  defaultValue?: any;
}

export interface ExportOptions {
  format: 'pdf' | 'png' | 'csv' | 'excel';
  filename?: string;
  quality?: number;
}

export interface ChartData {
  labels: string[];
  datasets: Dataset[];
}

export interface Dataset {
  label: string;
  data: number[];
  backgroundColor?: string | string[];
  borderColor?: string | string[];
  borderWidth?: number;
}
