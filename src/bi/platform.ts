import { CubeEngine } from './olap/cube-engine.js';
import { QueryParser } from './query/query-parser.js';
import { QueryCache } from './query/query-cache.js';
import { ChartGenerator } from './visualization/chart-generator.js';
import { DashboardManager } from './visualization/dashboard-manager.js';
import { CubeSchema, OLAPQuery, QueryResult } from './olap/types.js';
import { ChartConfig } from './visualization/types.js';

export interface BIPlatformConfig {
  cacheTTL?: number;
  cacheMaxEntries?: number;
  dashboardPath?: string;
}

export class BIPlatform {
  private cubeEngine: CubeEngine;
  private queryParser: QueryParser;
  private queryCache: QueryCache;
  private chartGenerator: ChartGenerator;
  private dashboardManager: DashboardManager;
  private initialized = false;

  constructor(config?: BIPlatformConfig) {
    this.cubeEngine = new CubeEngine();
    this.queryParser = new QueryParser();
    this.queryCache = new QueryCache({
      defaultTTL: config?.cacheTTL,
      maxEntries: config?.cacheMaxEntries,
    });
    this.chartGenerator = new ChartGenerator();
    this.dashboardManager = new DashboardManager(config?.dashboardPath);
  }

  async init(): Promise<void> {
    await this.dashboardManager.init();
    this.initialized = true;
    console.log('[BIPlatform] Initialized successfully');
  }

  private ensureInitialized(): void {
    if (!this.initialized) {
      throw new Error('BIPlatform not initialized. Call init() first.');
    }
  }

  // Cube Management
  registerCube(schema: CubeSchema): void {
    this.ensureInitialized();
    this.cubeEngine.registerCube(schema);
  }

  loadCubeData(cubeName: string, data: Record<string, any>[]): void {
    this.ensureInitialized();
    this.cubeEngine.loadData(cubeName, data);
    this.queryCache.invalidate(cubeName);
  }

  getCube(name: string): CubeSchema | undefined {
    return this.cubeEngine.getCube(name);
  }

  listCubes(): string[] {
    return this.cubeEngine.listCubes();
  }

  // Query Execution
  async executeQuery(query: OLAPQuery): Promise<QueryResult> {
    this.ensureInitialized();

    // Check cache first
    const cached = this.queryCache.get(query);
    if (cached) {
      return cached;
    }

    // Execute query
    const result = await this.cubeEngine.query(query);

    // Cache result
    this.queryCache.set(query, result);

    return result;
  }

  async executeSQLQuery(sql: string, cubeName: string): Promise<QueryResult> {
    this.ensureInitialized();
    const query = this.queryParser.parseSQL(sql, cubeName);
    return this.executeQuery(query);
  }

  async executeMDXQuery(mdx: string): Promise<QueryResult> {
    this.ensureInitialized();
    const query = this.queryParser.parseMDX(mdx);
    return this.executeQuery(query);
  }

  async executeJSONQuery(json: string | object): Promise<QueryResult> {
    this.ensureInitialized();
    const query = this.queryParser.parseJSON(json);
    return this.executeQuery(query);
  }

  // Query Building
  buildSQL(query: OLAPQuery): string {
    return this.queryParser.buildSQL(query);
  }

  parseSQL(sql: string, cubeName: string): OLAPQuery {
    return this.queryParser.parseSQL(sql, cubeName);
  }

  // Visualization
  generateChart(result: QueryResult, config: ChartConfig): any {
    this.ensureInitialized();
    const data = this.chartGenerator.generateChartData(result, config);
    return this.chartGenerator.generateChartJSConfig(data, config);
  }

  generateTable(result: QueryResult): string {
    this.ensureInitialized();
    return this.chartGenerator.generateTable(result);
  }

  generatePivotTable(result: QueryResult, rowDimensions: string[], columnDimension: string, measure: string): string {
    this.ensureInitialized();
    return this.chartGenerator.generatePivotTable(result, rowDimensions, columnDimension, measure);
  }

  // Dashboard Management
  async createDashboard(dashboard: any): Promise<any> {
    this.ensureInitialized();
    return this.dashboardManager.createDashboard(dashboard);
  }

  async updateDashboard(id: string, updates: any): Promise<any> {
    this.ensureInitialized();
    return this.dashboardManager.updateDashboard(id, updates);
  }

  async deleteDashboard(id: string): Promise<void> {
    this.ensureInitialized();
    return this.dashboardManager.deleteDashboard(id);
  }

  getDashboard(id: string): any {
    this.ensureInitialized();
    return this.dashboardManager.getDashboard(id);
  }

  listDashboards(): any[] {
    this.ensureInitialized();
    return this.dashboardManager.listDashboards();
  }

  async addWidget(dashboardId: string, widget: any): Promise<any> {
    this.ensureInitialized();
    return this.dashboardManager.addWidget(dashboardId, widget);
  }

  async updateWidget(dashboardId: string, widgetId: string, updates: any): Promise<any> {
    this.ensureInitialized();
    return this.dashboardManager.updateWidget(dashboardId, widgetId, updates);
  }

  async removeWidget(dashboardId: string, widgetId: string): Promise<void> {
    this.ensureInitialized();
    return this.dashboardManager.removeWidget(dashboardId, widgetId);
  }

  // Cache Management
  clearCache(cubeName?: string): void {
    this.queryCache.invalidate(cubeName);
    this.cubeEngine.clearCache(cubeName);
  }

  getCacheStats(): any {
    return this.queryCache.getStats();
  }

  getTopQueries(limit = 10): any[] {
    return this.queryCache.getTopQueries(limit);
  }

  // Analytics
  async getMetrics(cubeName: string): Promise<any> {
    this.ensureInitialized();
    const cube = this.cubeEngine.getCube(cubeName);
    if (!cube) {
      throw new Error(`Cube ${cubeName} not found`);
    }

    const metrics: any = {};

    // Get totals for each measure
    for (const measure of cube.measures) {
      const query: OLAPQuery = {
        cube: cubeName,
        dimensions: [],
        measures: [measure.name],
      };
      const result = await this.executeQuery(query);
      if (result.data.length > 0) {
        metrics[measure.name] = result.data[0][measure.name];
      }
    }

    return metrics;
  }

  async getDimensionValues(cubeName: string, dimension: string): Promise<any[]> {
    this.ensureInitialized();
    const query: OLAPQuery = {
      cube: cubeName,
      dimensions: [dimension],
      measures: [],
    };
    const result = await this.executeQuery(query);
    return result.data.map(row => row[dimension]);
  }

  // Export/Import
  async exportDashboard(id: string): Promise<string> {
    this.ensureInitialized();
    return this.dashboardManager.exportDashboard(id);
  }

  async importDashboard(json: string): Promise<any> {
    this.ensureInitialized();
    return this.dashboardManager.importDashboard(json);
  }

  // System Info
  getSystemInfo(): any {
    return {
      cubes: this.listCubes().length,
      dashboards: this.listDashboards().length,
      cacheStats: this.getCacheStats(),
      initialized: this.initialized,
    };
  }
}
