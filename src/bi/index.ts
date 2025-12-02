// Main BI Platform exports
export { BIPlatform } from './platform.js';
export type { BIPlatformConfig } from './platform.js';

// OLAP Engine
export { CubeEngine } from './olap/cube-engine.js';
export type {
  CubeSchema,
  Dimension,
  Measure,
  OLAPQuery,
  QueryResult,
  Filter,
  OrderBy,
  TimeRange,
  DrillOperation,
  PivotConfig,
  AggregatedData,
  AggregationType,
  DataType,
} from './olap/types.js';

// Query Engine
export { QueryParser } from './query/query-parser.js';
export { QueryCache } from './query/query-cache.js';
export type { ParsedQuery } from './query/query-parser.js';
export type { CacheEntry, CacheStats } from './query/query-cache.js';

// Visualization
export { ChartGenerator } from './visualization/chart-generator.js';
export { DashboardManager } from './visualization/dashboard-manager.js';
export type {
  ChartType,
  ChartConfig,
  Dashboard,
  Widget,
  ChartData,
  Dataset,
  ColorScheme,
  MetricConfig,
  TableConfig,
  ColumnConfig,
  ExportOptions,
} from './visualization/types.js';

// Features
export { AlertingEngine } from './features/alerting.js';
export type {
  Alert,
  AlertCondition,
  AlertFrequency,
  AlertTrigger,
} from './features/alerting.js';

export { NaturalLanguageQuery } from './features/nlq.js';
export { ExportEngine } from './features/export.js';
export type { ExportFormat } from './features/export.js';

// Server
export { createAPIRouter } from './server/api.js';
