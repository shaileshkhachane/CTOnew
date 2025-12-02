import express from 'express';
import cors from 'cors';
import { createServer } from 'http';
import { WebSocketServer, WebSocket } from 'ws';
import { BIPlatform } from '../platform.js';
import { createAPIRouter } from './api.js';
import { CubeSchema } from '../olap/types.js';

const PORT = process.env.PORT || 3000;
const WS_PORT = process.env.WS_PORT || 3001;

async function startServer() {
  // Initialize BI Platform
  const platform = new BIPlatform({
    cacheTTL: 300,
    cacheMaxEntries: 1000,
    dashboardPath: './dashboards',
  });

  await platform.init();

  // Register sample cubes from ETL data store
  await loadSampleData(platform);

  // Create Express app
  const app = express();
  
  app.use(cors());
  app.use(express.json({ limit: '10mb' }));
  app.use(express.urlencoded({ extended: true }));

  // Logging middleware
  app.use((req, res, next) => {
    const start = Date.now();
    res.on('finish', () => {
      const duration = Date.now() - start;
      console.log(`[API] ${req.method} ${req.path} - ${res.statusCode} (${duration}ms)`);
    });
    next();
  });

  // API routes
  app.use('/api', createAPIRouter(platform));

  // Serve static frontend (HTML)
  app.use(express.static('public'));

  // Root endpoint
  app.get('/', (_req, res) => {
    res.send(`
      <!DOCTYPE html>
      <html lang="en">
      <head>
        <meta charset="UTF-8">
        <meta name="viewport" content="width=device-width, initial-scale=1.0">
        <title>BI Platform</title>
        <style>
          body {
            font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Oxygen, Ubuntu, Cantarell, sans-serif;
            max-width: 1200px;
            margin: 0 auto;
            padding: 40px 20px;
            background: #f5f7fa;
          }
          h1 { color: #2c3e50; margin-bottom: 10px; }
          .subtitle { color: #7f8c8d; margin-bottom: 40px; }
          .card {
            background: white;
            border-radius: 8px;
            padding: 20px;
            margin-bottom: 20px;
            box-shadow: 0 2px 4px rgba(0,0,0,0.1);
          }
          .endpoint { 
            font-family: 'Courier New', monospace; 
            background: #ecf0f1; 
            padding: 8px 12px; 
            border-radius: 4px;
            margin: 8px 0;
            display: block;
          }
          .method {
            display: inline-block;
            padding: 2px 8px;
            border-radius: 3px;
            font-weight: bold;
            margin-right: 8px;
            font-size: 12px;
          }
          .get { background: #3498db; color: white; }
          .post { background: #2ecc71; color: white; }
          .put { background: #f39c12; color: white; }
          .delete { background: #e74c3c; color: white; }
          .feature-list { list-style: none; padding: 0; }
          .feature-list li { 
            padding: 8px 0; 
            border-bottom: 1px solid #ecf0f1;
          }
          .feature-list li:last-child { border-bottom: none; }
          .feature-list li:before { content: "✓ "; color: #2ecc71; font-weight: bold; }
        </style>
      </head>
      <body>
        <h1>🚀 BI Platform</h1>
        <p class="subtitle">Enterprise-grade Business Intelligence with OLAP, Query Engine & Visualization</p>
        
        <div class="card">
          <h2>🎯 Features</h2>
          <ul class="feature-list">
            <li><strong>OLAP Engine:</strong> Multi-dimensional analysis with drill-down, slice, dice, and pivot operations</li>
            <li><strong>Query Engine:</strong> SQL, MDX, and JSON query support with intelligent caching</li>
            <li><strong>Visualization:</strong> 10+ chart types including bar, line, pie, scatter, heatmap, and pivot tables</li>
            <li><strong>Dashboard Builder:</strong> Create, manage, and share interactive dashboards</li>
            <li><strong>Real-time Updates:</strong> WebSocket support for live data streaming</li>
            <li><strong>Performance:</strong> Pre-computed aggregates and LRU cache with hit rate tracking</li>
            <li><strong>Data Integration:</strong> Connect to CSV, PostgreSQL, REST APIs</li>
            <li><strong>Export:</strong> PDF, PNG, CSV, Excel export capabilities</li>
          </ul>
        </div>

        <div class="card">
          <h2>📊 API Endpoints</h2>
          
          <h3>Cubes</h3>
          <code class="endpoint"><span class="method get">GET</span> /api/cubes - List all cubes</code>
          <code class="endpoint"><span class="method get">GET</span> /api/cubes/:name - Get cube schema</code>
          <code class="endpoint"><span class="method get">GET</span> /api/cubes/:name/metrics - Get cube metrics</code>
          <code class="endpoint"><span class="method get">GET</span> /api/cubes/:name/dimensions/:dimension - Get dimension values</code>
          
          <h3>Queries</h3>
          <code class="endpoint"><span class="method post">POST</span> /api/query - Execute OLAP query</code>
          <code class="endpoint"><span class="method post">POST</span> /api/query/sql - Execute SQL query</code>
          <code class="endpoint"><span class="method post">POST</span> /api/query/mdx - Execute MDX query</code>
          
          <h3>Visualization</h3>
          <code class="endpoint"><span class="method post">POST</span> /api/visualize/chart - Generate chart</code>
          <code class="endpoint"><span class="method post">POST</span> /api/visualize/table - Generate table</code>
          <code class="endpoint"><span class="method post">POST</span> /api/visualize/pivot - Generate pivot table</code>
          
          <h3>Dashboards</h3>
          <code class="endpoint"><span class="method get">GET</span> /api/dashboards - List dashboards</code>
          <code class="endpoint"><span class="method get">GET</span> /api/dashboards/:id - Get dashboard</code>
          <code class="endpoint"><span class="method post">POST</span> /api/dashboards - Create dashboard</code>
          <code class="endpoint"><span class="method put">PUT</span> /api/dashboards/:id - Update dashboard</code>
          <code class="endpoint"><span class="method delete">DELETE</span> /api/dashboards/:id - Delete dashboard</code>
          
          <h3>Cache</h3>
          <code class="endpoint"><span class="method get">GET</span> /api/cache/stats - Get cache statistics</code>
          <code class="endpoint"><span class="method get">GET</span> /api/cache/top-queries - Get most frequent queries</code>
          <code class="endpoint"><span class="method post">POST</span> /api/cache/clear - Clear cache</code>
        </div>

        <div class="card">
          <h2>🔧 Quick Start</h2>
          <pre style="background: #2c3e50; color: #ecf0f1; padding: 15px; border-radius: 4px; overflow-x: auto;">
# Example: Execute a query
curl -X POST http://localhost:${PORT}/api/query \\
  -H "Content-Type: application/json" \\
  -d '{
    "cube": "sales",
    "dimensions": ["region"],
    "measures": ["amount"],
    "filters": [
      {"field": "region", "operator": "eq", "value": "North"}
    ]
  }'

# Example: Generate a chart
curl -X POST http://localhost:${PORT}/api/visualize/chart \\
  -H "Content-Type: application/json" \\
  -d '{
    "query": {
      "cube": "sales",
      "dimensions": ["region"],
      "measures": ["amount"]
    },
    "config": {
      "type": "bar",
      "title": "Sales by Region"
    }
  }'
          </pre>
        </div>

        <div class="card">
          <h2>📚 Documentation</h2>
          <p>For detailed documentation, query examples, and integration guides, see the README.md file.</p>
          <p><strong>WebSocket Server:</strong> ws://localhost:${WS_PORT}</p>
        </div>
      </body>
      </html>
    `);
  });

  // Start HTTP server
  const httpServer = createServer(app);
  httpServer.listen(PORT, () => {
    console.log(`[Server] HTTP server running on http://localhost:${PORT}`);
    console.log(`[Server] API available at http://localhost:${PORT}/api`);
  });

  // WebSocket server for real-time updates
  const wss = new WebSocketServer({ port: parseInt(WS_PORT as string) });
  
  wss.on('connection', (ws: WebSocket) => {
    console.log('[WebSocket] Client connected');

    ws.on('message', async (message: string) => {
      try {
        const data = JSON.parse(message.toString());
        
        if (data.type === 'query') {
          const result = await platform.executeQuery(data.query);
          ws.send(JSON.stringify({ type: 'result', data: result }));
        } else if (data.type === 'subscribe') {
          // Subscribe to cube updates
          ws.send(JSON.stringify({ 
            type: 'subscribed', 
            cube: data.cube,
            message: 'Successfully subscribed to cube updates' 
          }));
        }
      } catch (error: any) {
        ws.send(JSON.stringify({ type: 'error', error: error.message }));
      }
    });

    ws.on('close', () => {
      console.log('[WebSocket] Client disconnected');
    });

    // Send initial system info
    ws.send(JSON.stringify({ 
      type: 'connected', 
      info: platform.getSystemInfo() 
    }));
  });

  console.log(`[Server] WebSocket server running on ws://localhost:${WS_PORT}`);

  // Graceful shutdown
  const shutdown = async () => {
    console.log('[Server] Shutting down gracefully...');
    
    // Close WebSocket connections
    wss.clients.forEach((client) => {
      client.close();
    });
    wss.close();
    
    // Close HTTP server
    await new Promise<void>((resolve) => {
      httpServer.close(() => {
        console.log('[Server] HTTP server closed');
        resolve();
      });
    });
    
    console.log('[Server] Shutdown complete');
    process.exit(0);
  };

  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);

  return { httpServer, wss, platform };
}

async function loadSampleData(platform: BIPlatform): Promise<void> {
  // Define sample cube schema
  const salesCube: CubeSchema = {
    name: 'sales',
    factTable: 'fact_sales',
    dimensions: [
      { name: 'region', field: 'region', dataType: 'string' },
      { name: 'product_id', field: 'product_id', dataType: 'string' },
      { name: 'customer_id', field: 'customer_id', dataType: 'string' },
      { name: 'sale_date', field: 'sale_date', dataType: 'date' },
    ],
    measures: [
      { name: 'amount', field: 'amount', aggregation: 'sum' },
      { name: 'quantity', field: 'quantity', aggregation: 'sum' },
      { name: 'avg_amount', field: 'amount', aggregation: 'avg' },
      { name: 'transaction_count', field: 'id', aggregation: 'count' },
    ],
  };

  platform.registerCube(salesCube);

  // Load sample data
  const sampleData = [
    { id: '1', product_id: 'P1', customer_id: 'C1', quantity: 10, amount: 100, sale_date: new Date('2024-01-01'), region: 'North' },
    { id: '2', product_id: 'P2', customer_id: 'C2', quantity: 20, amount: 200, sale_date: new Date('2024-01-02'), region: 'South' },
    { id: '3', product_id: 'P1', customer_id: 'C3', quantity: 15, amount: 150, sale_date: new Date('2024-01-03'), region: 'North' },
    { id: '4', product_id: 'P3', customer_id: 'C1', quantity: 25, amount: 250, sale_date: new Date('2024-01-04'), region: 'East' },
    { id: '5', product_id: 'P2', customer_id: 'C4', quantity: 30, amount: 300, sale_date: new Date('2024-01-05'), region: 'West' },
    { id: '6', product_id: 'P1', customer_id: 'C2', quantity: 12, amount: 120, sale_date: new Date('2024-01-06'), region: 'North' },
    { id: '7', product_id: 'P3', customer_id: 'C3', quantity: 18, amount: 180, sale_date: new Date('2024-01-07'), region: 'South' },
    { id: '8', product_id: 'P2', customer_id: 'C4', quantity: 22, amount: 220, sale_date: new Date('2024-01-08'), region: 'East' },
  ];

  platform.loadCubeData('sales', sampleData);
  
  console.log('[Server] Loaded sample sales data');
}

// Start the server
startServer().catch((error) => {
  console.error('[Server] Failed to start:', error);
  process.exit(1);
});
