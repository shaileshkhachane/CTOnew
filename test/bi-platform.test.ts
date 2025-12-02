import { describe, it, expect, beforeEach } from 'vitest';
import { BIPlatform, CubeSchema, OLAPQuery } from '../src/bi/index.js';

describe('BI Platform', () => {
  let platform: BIPlatform;
  let salesCube: CubeSchema;
  let sampleData: any[];

  beforeEach(async () => {
    platform = new BIPlatform({
      cacheTTL: 60,
      cacheMaxEntries: 100,
    });
    await platform.init();

    salesCube = {
      name: 'sales',
      factTable: 'fact_sales',
      dimensions: [
        { name: 'region', field: 'region', dataType: 'string' },
        { name: 'product_id', field: 'product_id', dataType: 'string' },
      ],
      measures: [
        { name: 'amount', field: 'amount', aggregation: 'sum' },
        { name: 'quantity', field: 'quantity', aggregation: 'sum' },
      ],
    };

    platform.registerCube(salesCube);

    sampleData = [
      { id: '1', region: 'North', product_id: 'P1', amount: 100, quantity: 10 },
      { id: '2', region: 'South', product_id: 'P2', amount: 200, quantity: 20 },
      { id: '3', region: 'North', product_id: 'P1', amount: 150, quantity: 15 },
      { id: '4', region: 'East', product_id: 'P3', amount: 300, quantity: 30 },
    ];

    platform.loadCubeData('sales', sampleData);
  });

  describe('Cube Management', () => {
    it('should register a cube', () => {
      const cube = platform.getCube('sales');
      expect(cube).toBeDefined();
      expect(cube?.name).toBe('sales');
    });

    it('should list registered cubes', () => {
      const cubes = platform.listCubes();
      expect(cubes).toContain('sales');
    });

    it('should load data into cube', () => {
      // Data is already loaded in beforeEach
      const cubes = platform.listCubes();
      expect(cubes.length).toBeGreaterThan(0);
    });
  });

  describe('Query Execution', () => {
    it('should execute a simple query', async () => {
      const query: OLAPQuery = {
        cube: 'sales',
        dimensions: ['region'],
        measures: ['amount'],
      };

      const result = await platform.executeQuery(query);
      expect(result.data.length).toBeGreaterThan(0);
      expect(result.dimensions).toContain('region');
      expect(result.measures).toContain('amount');
    });

    it('should apply filters', async () => {
      const query: OLAPQuery = {
        cube: 'sales',
        dimensions: ['region'],
        measures: ['amount'],
        filters: [{ field: 'region', operator: 'eq', value: 'North' }],
      };

      const result = await platform.executeQuery(query);
      expect(result.data.length).toBe(1);
      expect(result.data[0].region).toBe('North');
    });

    it('should apply ordering', async () => {
      const query: OLAPQuery = {
        cube: 'sales',
        dimensions: ['region'],
        measures: ['amount'],
        orderBy: [{ field: 'amount', direction: 'desc' }],
      };

      const result = await platform.executeQuery(query);
      expect(result.data.length).toBeGreaterThan(0);
      
      // Check if ordered descending
      for (let i = 1; i < result.data.length; i++) {
        expect(result.data[i - 1].amount).toBeGreaterThanOrEqual(result.data[i].amount);
      }
    });

    it('should apply limit', async () => {
      const query: OLAPQuery = {
        cube: 'sales',
        dimensions: ['region'],
        measures: ['amount'],
        limit: 2,
      };

      const result = await platform.executeQuery(query);
      expect(result.data.length).toBeLessThanOrEqual(2);
    });

    it('should aggregate measures', async () => {
      const query: OLAPQuery = {
        cube: 'sales',
        dimensions: ['region'],
        measures: ['amount', 'quantity'],
      };

      const result = await platform.executeQuery(query);
      const northData = result.data.find(r => r.region === 'North');
      
      expect(northData).toBeDefined();
      expect(northData?.amount).toBe(250); // 100 + 150
      expect(northData?.quantity).toBe(25); // 10 + 15
    });
  });

  describe('SQL Query', () => {
    it('should parse and execute SQL query', async () => {
      const sql = "SELECT region, SUM(amount) as amount FROM sales GROUP BY region";
      const result = await platform.executeSQLQuery(sql, 'sales');
      
      expect(result.data.length).toBeGreaterThan(0);
      expect(result.dimensions).toContain('region');
    });
  });

  describe('Cache', () => {
    it('should cache query results', async () => {
      const query: OLAPQuery = {
        cube: 'sales',
        dimensions: ['region'],
        measures: ['amount'],
      };

      // First execution
      const result1 = await platform.executeQuery(query);
      expect(result1.cached).toBe(false);

      // Second execution should be cached
      const result2 = await platform.executeQuery(query);
      expect(result2.cached).toBe(true);
    });

    it('should clear cache', async () => {
      const query: OLAPQuery = {
        cube: 'sales',
        dimensions: ['region'],
        measures: ['amount'],
      };

      await platform.executeQuery(query);
      platform.clearCache('sales');

      const stats = platform.getCacheStats();
      expect(stats.entries).toBe(0);
    });

    it('should track cache statistics', async () => {
      const query: OLAPQuery = {
        cube: 'sales',
        dimensions: ['region'],
        measures: ['amount'],
      };

      await platform.executeQuery(query);
      await platform.executeQuery(query);

      const stats = platform.getCacheStats();
      expect(stats.totalQueries).toBeGreaterThan(0);
      expect(stats.cacheHits).toBeGreaterThan(0);
    });
  });

  describe('Visualization', () => {
    it('should generate chart configuration', async () => {
      const query: OLAPQuery = {
        cube: 'sales',
        dimensions: ['region'],
        measures: ['amount'],
      };

      const result = await platform.executeQuery(query);
      const chart = platform.generateChart(result, {
        type: 'bar',
        title: 'Sales by Region',
      });

      expect(chart.type).toBe('bar');
      expect(chart.data).toBeDefined();
      expect(chart.options).toBeDefined();
    });

    it('should generate HTML table', async () => {
      const query: OLAPQuery = {
        cube: 'sales',
        dimensions: ['region'],
        measures: ['amount'],
      };

      const result = await platform.executeQuery(query);
      const table = platform.generateTable(result);

      expect(table).toContain('<table');
      expect(table).toContain('region');
      expect(table).toContain('amount');
    });
  });

  describe('Dashboard Management', () => {
    it('should create a dashboard', async () => {
      const dashboard = await platform.createDashboard({
        name: 'Test Dashboard',
        description: 'Test',
        layout: { type: 'grid', columns: 12 },
        widgets: [],
      });

      expect(dashboard.id).toBeDefined();
      expect(dashboard.name).toBe('Test Dashboard');
    });

    it('should list dashboards', async () => {
      await platform.createDashboard({
        name: 'Dashboard 1',
        layout: { type: 'grid', columns: 12 },
        widgets: [],
      });

      const dashboards = platform.listDashboards();
      expect(dashboards.length).toBeGreaterThan(0);
    });

    it('should add widget to dashboard', async () => {
      const dashboard = await platform.createDashboard({
        name: 'Test Dashboard',
        layout: { type: 'grid', columns: 12 },
        widgets: [],
      });

      const widget = await platform.addWidget(dashboard.id, {
        type: 'chart',
        config: { type: 'bar', title: 'Test' },
        position: { x: 0, y: 0, width: 6, height: 4 },
      });

      expect(widget.id).toBeDefined();
      expect(widget.type).toBe('chart');
    });
  });

  describe('Metrics', () => {
    it('should get cube metrics', async () => {
      const metrics = await platform.getMetrics('sales');
      
      expect(metrics.amount).toBeDefined();
      expect(metrics.quantity).toBeDefined();
      expect(metrics.amount).toBe(750); // Sum of all amounts
    });

    it('should get dimension values', async () => {
      const values = await platform.getDimensionValues('sales', 'region');
      
      expect(values).toContain('North');
      expect(values).toContain('South');
      expect(values).toContain('East');
    });
  });

  describe('System Info', () => {
    it('should return system information', () => {
      const info = platform.getSystemInfo();
      
      expect(info.cubes).toBeGreaterThan(0);
      expect(info.initialized).toBe(true);
      expect(info.cacheStats).toBeDefined();
    });
  });
});
