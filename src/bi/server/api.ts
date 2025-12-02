import express, { Request, Response, Router } from 'express';
import { BIPlatform } from '../platform.js';
import { OLAPQuery } from '../olap/types.js';
import { ChartConfig } from '../visualization/types.js';

export function createAPIRouter(platform: BIPlatform): Router {
  const router = express.Router();

  // Health check
  router.get('/health', (_req: Request, res: Response) => {
    res.json({ status: 'ok', ...platform.getSystemInfo() });
  });

  // Cube endpoints
  router.get('/cubes', (_req: Request, res: Response) => {
    try {
      const cubes = platform.listCubes();
      res.json({ cubes });
    } catch (error: any) {
      res.status(500).json({ error: error.message });
    }
  });

  router.get('/cubes/:name', (req: Request, res: Response): void => {
    try {
      const cube = platform.getCube(req.params.name);
      if (!cube) {
        res.status(404).json({ error: 'Cube not found' });
        return;
      }
      res.json(cube);
    } catch (error: any) {
      res.status(500).json({ error: error.message });
    }
  });

  router.get('/cubes/:name/dimensions/:dimension', async (req: Request, res: Response) => {
    try {
      const values = await platform.getDimensionValues(req.params.name, req.params.dimension);
      res.json({ dimension: req.params.dimension, values });
    } catch (error: any) {
      res.status(500).json({ error: error.message });
    }
  });

  router.get('/cubes/:name/metrics', async (req: Request, res: Response) => {
    try {
      const metrics = await platform.getMetrics(req.params.name);
      res.json(metrics);
    } catch (error: any) {
      res.status(500).json({ error: error.message });
    }
  });

  // Query endpoints
  router.post('/query', async (req: Request, res: Response) => {
    try {
      const query: OLAPQuery = req.body;
      
      // Validate required fields
      if (!query.cube) {
        res.status(400).json({ error: 'Missing required field: cube' });
        return;
      }
      if (!query.dimensions && !query.measures) {
        res.status(400).json({ error: 'At least one dimension or measure is required' });
        return;
      }
      
      const result = await platform.executeQuery(query);
      res.json(result);
    } catch (error: any) {
      res.status(500).json({ error: error.message });
    }
  });

  router.post('/query/sql', async (req: Request, res: Response): Promise<void> => {
    try {
      const { sql, cube } = req.body;
      if (!sql || !cube) {
        res.status(400).json({ error: 'Missing sql or cube parameter' });
        return;
      }
      const result = await platform.executeSQLQuery(sql, cube);
      res.json(result);
    } catch (error: any) {
      res.status(500).json({ error: error.message });
    }
  });

  router.post('/query/mdx', async (req: Request, res: Response): Promise<void> => {
    try {
      const { mdx } = req.body;
      if (!mdx) {
        res.status(400).json({ error: 'Missing mdx parameter' });
        return;
      }
      const result = await platform.executeMDXQuery(mdx);
      res.json(result);
    } catch (error: any) {
      res.status(500).json({ error: error.message });
    }
  });

  // Visualization endpoints
  router.post('/visualize/chart', async (req: Request, res: Response) => {
    try {
      const { query, config }: { query: OLAPQuery; config: ChartConfig } = req.body;
      
      // Validate required fields
      if (!query) {
        res.status(400).json({ error: 'Missing required field: query' });
        return;
      }
      if (!config || !config.type) {
        res.status(400).json({ error: 'Missing required field: config.type' });
        return;
      }
      
      const result = await platform.executeQuery(query);
      const chart = platform.generateChart(result, config);
      res.json({ chart, result });
    } catch (error: any) {
      res.status(500).json({ error: error.message });
    }
  });

  router.post('/visualize/table', async (req: Request, res: Response) => {
    try {
      const query: OLAPQuery = req.body;
      const result = await platform.executeQuery(query);
      const table = platform.generateTable(result);
      res.json({ html: table, result });
    } catch (error: any) {
      res.status(500).json({ error: error.message });
    }
  });

  router.post('/visualize/pivot', async (req: Request, res: Response): Promise<void> => {
    try {
      const { query, rowDimensions, columnDimension, measure } = req.body;
      if (!query || !rowDimensions || !columnDimension || !measure) {
        res.status(400).json({ error: 'Missing required parameters' });
        return;
      }
      const result = await platform.executeQuery(query);
      const pivot = platform.generatePivotTable(result, rowDimensions, columnDimension, measure);
      res.json({ html: pivot, result });
    } catch (error: any) {
      res.status(500).json({ error: error.message });
    }
  });

  // Dashboard endpoints
  router.get('/dashboards', (_req: Request, res: Response) => {
    try {
      const dashboards = platform.listDashboards();
      res.json({ dashboards });
    } catch (error: any) {
      res.status(500).json({ error: error.message });
    }
  });

  router.get('/dashboards/:id', (req: Request, res: Response): void => {
    try {
      const dashboard = platform.getDashboard(req.params.id);
      if (!dashboard) {
        res.status(404).json({ error: 'Dashboard not found' });
        return;
      }
      res.json(dashboard);
    } catch (error: any) {
      res.status(500).json({ error: error.message });
    }
  });

  router.post('/dashboards', async (req: Request, res: Response) => {
    try {
      const dashboardData = req.body;
      
      // Validate required fields
      if (!dashboardData.name) {
        res.status(400).json({ error: 'Missing required field: name' });
        return;
      }
      if (!dashboardData.layout) {
        res.status(400).json({ error: 'Missing required field: layout' });
        return;
      }
      
      const dashboard = await platform.createDashboard(dashboardData);
      res.status(201).json(dashboard);
    } catch (error: any) {
      res.status(500).json({ error: error.message });
    }
  });

  router.put('/dashboards/:id', async (req: Request, res: Response) => {
    try {
      const dashboard = await platform.updateDashboard(req.params.id, req.body);
      res.json(dashboard);
    } catch (error: any) {
      res.status(500).json({ error: error.message });
    }
  });

  router.delete('/dashboards/:id', async (req: Request, res: Response) => {
    try {
      await platform.deleteDashboard(req.params.id);
      res.status(204).send();
    } catch (error: any) {
      res.status(500).json({ error: error.message });
    }
  });

  router.get('/dashboards/:id/export', async (req: Request, res: Response) => {
    try {
      const json = await platform.exportDashboard(req.params.id);
      res.setHeader('Content-Type', 'application/json');
      res.setHeader('Content-Disposition', `attachment; filename=dashboard-${req.params.id}.json`);
      res.send(json);
    } catch (error: any) {
      res.status(500).json({ error: error.message });
    }
  });

  router.post('/dashboards/import', async (req: Request, res: Response) => {
    try {
      const dashboard = await platform.importDashboard(req.body);
      res.status(201).json(dashboard);
    } catch (error: any) {
      res.status(500).json({ error: error.message });
    }
  });

  // Widget endpoints
  router.post('/dashboards/:id/widgets', async (req: Request, res: Response) => {
    try {
      const widget = await platform.addWidget(req.params.id, req.body);
      res.status(201).json(widget);
    } catch (error: any) {
      res.status(500).json({ error: error.message });
    }
  });

  router.put('/dashboards/:dashboardId/widgets/:widgetId', async (req: Request, res: Response) => {
    try {
      const widget = await platform.updateWidget(req.params.dashboardId, req.params.widgetId, req.body);
      res.json(widget);
    } catch (error: any) {
      res.status(500).json({ error: error.message });
    }
  });

  router.delete('/dashboards/:dashboardId/widgets/:widgetId', async (req: Request, res: Response) => {
    try {
      await platform.removeWidget(req.params.dashboardId, req.params.widgetId);
      res.status(204).send();
    } catch (error: any) {
      res.status(500).json({ error: error.message });
    }
  });

  // Cache endpoints
  router.get('/cache/stats', (_req: Request, res: Response) => {
    try {
      const stats = platform.getCacheStats();
      res.json(stats);
    } catch (error: any) {
      res.status(500).json({ error: error.message });
    }
  });

  router.get('/cache/top-queries', (req: Request, res: Response) => {
    try {
      const limit = parseInt(req.query.limit as string) || 10;
      const queries = platform.getTopQueries(limit);
      res.json({ queries });
    } catch (error: any) {
      res.status(500).json({ error: error.message });
    }
  });

  router.post('/cache/clear', (req: Request, res: Response) => {
    try {
      const { cube } = req.body;
      platform.clearCache(cube);
      res.json({ message: 'Cache cleared successfully' });
    } catch (error: any) {
      res.status(500).json({ error: error.message });
    }
  });

  return router;
}
