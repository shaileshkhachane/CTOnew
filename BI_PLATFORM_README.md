# 🚀 Enterprise BI Platform

A comprehensive Business Intelligence platform with OLAP engine, query engine, and visualization capabilities - built to match and exceed modern BI tools like Tableau, Power BI, and Looker.

## 🎯 Features

### OLAP Engine
- **Multi-dimensional Analysis**: Slice, dice, drill-down, drill-up, and pivot operations
- **Pre-computed Aggregates**: Lightning-fast queries with intelligent caching
- **Time Intelligence**: YTD, MTD, QTD, period-over-period comparisons
- **Hierarchies**: Support for dimension hierarchies and drill operations
- **Calculated Measures**: Custom formulas and aggregations

### Query Engine
- **Multiple Query Languages**: 
  - SQL-like syntax
  - MDX (Multi-Dimensional Expressions)
  - JSON-based queries
- **Natural Language Queries**: AI-powered query generation from plain English
- **Query Optimization**: Automatic query rewriting and optimization
- **Smart Caching**: LRU cache with configurable TTL and hit rate tracking
- **Query Builder**: Programmatic query construction with validation

### Visualization
- **10+ Chart Types**:
  - Bar, Line, Area, Pie Charts
  - Scatter plots, Heatmaps
  - Tables, Pivot Tables
  - Gauges, Treemaps, Funnels
- **Interactive Features**:
  - Drill-down and drill-through
  - Cross-filtering
  - Dynamic tooltips
  - Export to PNG, PDF, CSV
- **Dashboard Builder**:
  - Drag-and-drop interface
  - Responsive layouts
  - Real-time updates
  - Widget management

### Advanced Features
- **Alerting Engine**: Threshold-based alerts with email notifications
- **Scheduled Reports**: Automated report generation and distribution
- **Export Capabilities**: CSV, JSON, HTML, Markdown, Excel formats
- **Real-time Updates**: WebSocket support for live data streaming
- **Row-Level Security**: User-based data access control (planned)
- **Collaboration**: Share dashboards and annotations
- **Version Control**: Dashboard versioning and rollback

### Performance
- **Pre-aggregation**: Pre-computed aggregates for common queries
- **Column Store**: Optimized data storage for analytical queries
- **Compression**: Efficient memory usage
- **Partitioning**: Support for data partitioning strategies
- **Parallel Processing**: Multi-threaded query execution (planned)

## 📦 Installation

```bash
# Install dependencies
pnpm install

# Build the project
pnpm build
```

## 🚀 Quick Start

### Start the BI Server

```bash
# Development mode (with auto-reload)
pnpm bi:dev

# Production mode
pnpm bi:start
```

The server will start on:
- **HTTP API**: http://localhost:3000
- **WebSocket**: ws://localhost:3001

### Access the Web Interface

Open your browser to http://localhost:3000 to see the interactive API documentation and examples.

## 📊 Usage Examples

### 1. Execute an OLAP Query

```bash
curl -X POST http://localhost:3000/api/query \
  -H "Content-Type: application/json" \
  -d '{
    "cube": "sales",
    "dimensions": ["region", "product_id"],
    "measures": ["amount", "quantity"],
    "filters": [
      {
        "field": "region",
        "operator": "in",
        "value": ["North", "South"]
      }
    ],
    "orderBy": [
      {
        "field": "amount",
        "direction": "desc"
      }
    ],
    "limit": 10
  }'
```

### 2. Execute SQL Query

```bash
curl -X POST http://localhost:3000/api/query/sql \
  -H "Content-Type: application/json" \
  -d '{
    "cube": "sales",
    "sql": "SELECT region, SUM(amount) as total FROM sales WHERE region = '\''North'\'' GROUP BY region ORDER BY total DESC"
  }'
```

### 3. Natural Language Query

```bash
curl -X POST http://localhost:3000/api/query/nlq \
  -H "Content-Type: application/json" \
  -d '{
    "question": "Show me top 10 regions by total sales",
    "cube": "sales"
  }'
```

### 4. Generate Visualization

```bash
curl -X POST http://localhost:3000/api/visualize/chart \
  -H "Content-Type: application/json" \
  -d '{
    "query": {
      "cube": "sales",
      "dimensions": ["region"],
      "measures": ["amount"]
    },
    "config": {
      "type": "bar",
      "title": "Sales by Region",
      "colors": "blue",
      "xAxis": {
        "label": "Region"
      },
      "yAxis": {
        "label": "Total Sales"
      }
    }
  }'
```

### 5. Create Dashboard

```bash
curl -X POST http://localhost:3000/api/dashboards \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Sales Dashboard",
    "description": "Overview of sales performance",
    "layout": {
      "type": "grid",
      "columns": 12,
      "gap": 16
    },
    "widgets": [
      {
        "type": "chart",
        "query": {
          "cube": "sales",
          "dimensions": ["region"],
          "measures": ["amount"]
        },
        "config": {
          "type": "bar",
          "title": "Sales by Region"
        },
        "position": {
          "x": 0,
          "y": 0,
          "width": 6,
          "height": 4
        }
      }
    ]
  }'
```

### 6. Create Alert

```bash
curl -X POST http://localhost:3000/api/alerts \
  -H "Content-Type: application/json" \
  -d '{
    "name": "High Sales Alert",
    "query": {
      "cube": "sales",
      "dimensions": [],
      "measures": ["amount"]
    },
    "condition": {
      "field": "amount",
      "operator": "gt",
      "threshold": 10000
    },
    "frequency": "hourly",
    "enabled": true,
    "recipients": ["admin@company.com"]
  }'
```

### 7. Export Results

```bash
# Export to CSV
curl -X POST http://localhost:3000/api/export/csv \
  -H "Content-Type: application/json" \
  -d '{
    "query": {
      "cube": "sales",
      "dimensions": ["region"],
      "measures": ["amount"]
    }
  }' > results.csv

# Export to Excel
curl -X POST http://localhost:3000/api/export/excel \
  -H "Content-Type: application/json" \
  -d '{
    "query": {
      "cube": "sales",
      "dimensions": ["region"],
      "measures": ["amount"]
    }
  }' > results.xls
```

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                      BI Platform                             │
├─────────────────────────────────────────────────────────────┤
│                                                               │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐      │
│  │ Query Parser │  │  OLAP Engine │  │ Chart Gen    │      │
│  │ - SQL        │  │ - Aggregates │  │ - 10+ Types  │      │
│  │ - MDX        │  │ - Dimensions │  │ - Interactive│      │
│  │ - NLQ        │  │ - Measures   │  │ - Export     │      │
│  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘      │
│         │                 │                  │               │
│         └─────────────────┼──────────────────┘               │
│                           │                                  │
│                    ┌──────▼───────┐                          │
│                    │ Query Cache  │                          │
│                    │ - LRU        │                          │
│                    │ - TTL        │                          │
│                    └──────┬───────┘                          │
│                           │                                  │
├───────────────────────────┼──────────────────────────────────┤
│                    ┌──────▼───────┐                          │
│                    │ Data Store   │                          │
│                    │ - In-Memory  │                          │
│                    │ - PostgreSQL │                          │
│                    └──────────────┘                          │
└─────────────────────────────────────────────────────────────┘
```

## 📚 API Reference

### Cubes

- `GET /api/cubes` - List all registered cubes
- `GET /api/cubes/:name` - Get cube schema
- `GET /api/cubes/:name/metrics` - Get aggregate metrics
- `GET /api/cubes/:name/dimensions/:dimension` - Get dimension values

### Queries

- `POST /api/query` - Execute OLAP query
- `POST /api/query/sql` - Execute SQL query
- `POST /api/query/mdx` - Execute MDX query
- `POST /api/query/nlq` - Execute natural language query

### Visualization

- `POST /api/visualize/chart` - Generate chart configuration
- `POST /api/visualize/table` - Generate HTML table
- `POST /api/visualize/pivot` - Generate pivot table

### Dashboards

- `GET /api/dashboards` - List all dashboards
- `GET /api/dashboards/:id` - Get dashboard
- `POST /api/dashboards` - Create dashboard
- `PUT /api/dashboards/:id` - Update dashboard
- `DELETE /api/dashboards/:id` - Delete dashboard
- `GET /api/dashboards/:id/export` - Export dashboard
- `POST /api/dashboards/import` - Import dashboard

### Widgets

- `POST /api/dashboards/:id/widgets` - Add widget to dashboard
- `PUT /api/dashboards/:dashboardId/widgets/:widgetId` - Update widget
- `DELETE /api/dashboards/:dashboardId/widgets/:widgetId` - Remove widget

### Cache

- `GET /api/cache/stats` - Get cache statistics
- `GET /api/cache/top-queries` - Get most frequent queries
- `POST /api/cache/clear` - Clear cache

### Alerts

- `GET /api/alerts` - List all alerts
- `POST /api/alerts` - Create alert
- `PUT /api/alerts/:id` - Update alert
- `DELETE /api/alerts/:id` - Delete alert

### Export

- `POST /api/export/csv` - Export to CSV
- `POST /api/export/excel` - Export to Excel
- `POST /api/export/json` - Export to JSON
- `POST /api/export/html` - Export to HTML

## 🎨 Cube Schema Definition

```typescript
const salesCube: CubeSchema = {
  name: 'sales',
  factTable: 'fact_sales',
  dimensions: [
    {
      name: 'region',
      field: 'region',
      dataType: 'string',
      sortOrder: 'asc'
    },
    {
      name: 'product_id',
      field: 'product_id',
      dataType: 'string'
    },
    {
      name: 'sale_date',
      field: 'sale_date',
      dataType: 'date',
      hierarchy: ['year', 'quarter', 'month', 'day']
    }
  ],
  measures: [
    {
      name: 'total_amount',
      field: 'amount',
      aggregation: 'sum',
      format: 'currency'
    },
    {
      name: 'avg_amount',
      field: 'amount',
      aggregation: 'avg',
      format: 'currency'
    },
    {
      name: 'transaction_count',
      field: 'id',
      aggregation: 'count'
    }
  ],
  timeGrain: 'day'
};
```

## 🔧 Configuration

### Environment Variables

```bash
PORT=3000                    # HTTP server port
WS_PORT=3001                # WebSocket server port
CACHE_TTL=300               # Cache TTL in seconds
CACHE_MAX_ENTRIES=1000      # Maximum cache entries
DASHBOARD_PATH=./dashboards # Dashboard persistence path
```

## 🧪 Testing

```bash
# Run all tests
pnpm test

# Run tests in watch mode
pnpm test:watch

# Type checking
pnpm typecheck

# Linting
pnpm lint
```

## 📈 Performance Tuning

### Pre-computed Aggregates

The OLAP engine automatically pre-computes aggregates for common dimension combinations (up to 3 dimensions). This provides sub-millisecond query response times for cached aggregations.

### Query Cache

Configure cache settings based on your workload:

```typescript
const platform = new BIPlatform({
  cacheTTL: 300,          // 5 minutes
  cacheMaxEntries: 1000   // Max 1000 cached queries
});
```

### Memory Management

For large datasets, consider:
- Partitioning data by time periods
- Using PostgreSQL backend instead of in-memory
- Implementing data sampling for exploratory analysis

## 🔒 Security (Planned)

- **Authentication**: OAuth 2.0, JWT tokens
- **Row-Level Security**: Filter data based on user permissions
- **Column-Level Security**: Hide sensitive fields
- **API Rate Limiting**: Protect against abuse
- **Audit Logging**: Track all queries and data access

## 🛣️ Roadmap

- [ ] Advanced predictive analytics and ML integration
- [ ] Support for real-time streaming data
- [ ] Column-store optimizations
- [ ] Distributed query execution
- [ ] Advanced security features
- [ ] Mobile app support
- [ ] Embedded analytics SDK
- [ ] Natural language query improvements

## 📝 License

MIT

## 🤝 Contributing

Contributions are welcome! Please see CONTRIBUTING.md for guidelines.

## 📞 Support

For support, please open an issue on GitHub or contact support@biplatform.io
