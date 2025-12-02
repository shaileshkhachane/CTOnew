import { BIPlatform, CubeSchema, OLAPQuery } from '../src/bi/index.js';

/**
 * Complete BI Platform Demo
 * Demonstrates all major features of the BI platform
 */
async function demo() {
  console.log('🚀 BI Platform Demo\n');

  // 1. Initialize the platform
  console.log('1️⃣  Initializing BI Platform...');
  const platform = new BIPlatform({
    cacheTTL: 300,
    cacheMaxEntries: 1000,
    dashboardPath: './demo-dashboards',
  });
  await platform.init();
  console.log('✅ Platform initialized\n');

  // 2. Define and register a cube
  console.log('2️⃣  Registering Sales Cube...');
  const salesCube: CubeSchema = {
    name: 'sales',
    factTable: 'fact_sales',
    dimensions: [
      { name: 'region', field: 'region', dataType: 'string' },
      { name: 'product_category', field: 'product_category', dataType: 'string' },
      { name: 'customer_segment', field: 'customer_segment', dataType: 'string' },
      { name: 'sale_date', field: 'sale_date', dataType: 'date' },
    ],
    measures: [
      { name: 'total_amount', field: 'amount', aggregation: 'sum' },
      { name: 'avg_amount', field: 'amount', aggregation: 'avg' },
      { name: 'total_quantity', field: 'quantity', aggregation: 'sum' },
      { name: 'transaction_count', field: 'id', aggregation: 'count' },
    ],
  };
  platform.registerCube(salesCube);
  console.log('✅ Cube registered\n');

  // 3. Load sample data
  console.log('3️⃣  Loading sample data...');
  const sampleData = generateSampleData(1000);
  platform.loadCubeData('sales', sampleData);
  console.log(`✅ Loaded ${sampleData.length} records\n`);

  // 4. Execute various types of queries
  console.log('4️⃣  Executing queries...\n');

  // Simple aggregation
  console.log('   a) Simple aggregation by region:');
  const query1: OLAPQuery = {
    cube: 'sales',
    dimensions: ['region'],
    measures: ['total_amount', 'transaction_count'],
    orderBy: [{ field: 'total_amount', direction: 'desc' }],
  };
  const result1 = await platform.executeQuery(query1);
  console.log(`      Found ${result1.data.length} regions`);
  console.log(`      Execution time: ${result1.executionTime}ms`);
  console.log(`      Sample:`, result1.data.slice(0, 2));
  console.log();

  // Multi-dimensional analysis
  console.log('   b) Multi-dimensional analysis:');
  const query2: OLAPQuery = {
    cube: 'sales',
    dimensions: ['region', 'product_category'],
    measures: ['total_amount', 'avg_amount'],
    filters: [{ field: 'region', operator: 'in', value: ['North', 'South'] }],
  };
  const result2 = await platform.executeQuery(query2);
  console.log(`      Found ${result2.data.length} combinations`);
  console.log(`      Cached: ${result2.cached}`);
  console.log(`      Sample:`, result2.data.slice(0, 2));
  console.log();

  // With time range
  console.log('   c) Query with time range (last 30 days):');
  const query3: OLAPQuery = {
    cube: 'sales',
    dimensions: ['region'],
    measures: ['total_amount'],
    timeRange: { field: 'sale_date', period: 'last_30_days' },
  };
  const result3 = await platform.executeQuery(query3);
  console.log(`      Found ${result3.data.length} regions`);
  console.log(`      Data:`, result3.data);
  console.log();

  // 5. SQL Query
  console.log('5️⃣  Executing SQL query...');
  const sqlResult = await platform.executeSQLQuery(
    "SELECT region, SUM(amount) as total FROM sales WHERE region = 'North' GROUP BY region",
    'sales'
  );
  console.log(`   Found ${sqlResult.data.length} results`);
  console.log(`   Data:`, sqlResult.data);
  console.log();

  // 6. Get metrics
  console.log('6️⃣  Getting cube metrics...');
  const metrics = await platform.getMetrics('sales');
  console.log('   Metrics:', metrics);
  console.log();

  // 7. Generate visualizations
  console.log('7️⃣  Generating visualizations...\n');

  console.log('   a) Bar chart:');
  const chartConfig1 = {
    type: 'bar' as const,
    title: 'Sales by Region',
    colors: 'blue' as const,
  };
  const chart1 = platform.generateChart(result1, chartConfig1);
  console.log(`      Chart type: ${chart1.type}`);
  console.log(`      Data points: ${chart1.data.datasets[0].data.length}`);
  console.log();

  console.log('   b) HTML table:');
  const table = platform.generateTable(result1);
  console.log(`      Table size: ${table.length} characters`);
  console.log();

  // 8. Create dashboard
  console.log('8️⃣  Creating dashboard...');
  const dashboard = await platform.createDashboard({
    name: 'Sales Performance Dashboard',
    description: 'Overview of sales metrics and trends',
    layout: {
      type: 'grid',
      columns: 12,
      gap: 16,
    },
    widgets: [
      {
        type: 'chart',
        query: query1,
        config: chartConfig1,
        position: { x: 0, y: 0, width: 6, height: 4 },
      },
      {
        type: 'metric',
        config: {
          title: 'Total Revenue',
          value: metrics.total_amount,
          format: 'currency',
        },
        position: { x: 6, y: 0, width: 3, height: 2 },
      },
    ],
  });
  console.log(`   ✅ Created dashboard: ${dashboard.id}`);
  console.log(`   Widgets: ${dashboard.widgets.length}`);
  console.log();

  // 9. Cache statistics
  console.log('9️⃣  Cache statistics...');
  const cacheStats = platform.getCacheStats();
  console.log('   Stats:', cacheStats);
  console.log();

  // 10. System info
  console.log('🔟 System information...');
  const systemInfo = platform.getSystemInfo();
  console.log('   Info:', systemInfo);
  console.log();

  console.log('✅ Demo completed successfully!\n');
}

function generateSampleData(count: number): any[] {
  const regions = ['North', 'South', 'East', 'West'];
  const categories = ['Electronics', 'Clothing', 'Food', 'Books', 'Toys'];
  const segments = ['Enterprise', 'SMB', 'Consumer'];
  const data: any[] = [];

  for (let i = 0; i < count; i++) {
    const daysAgo = Math.floor(Math.random() * 365);
    const date = new Date();
    date.setDate(date.getDate() - daysAgo);

    data.push({
      id: `S${i + 1}`,
      region: regions[Math.floor(Math.random() * regions.length)],
      product_category: categories[Math.floor(Math.random() * categories.length)],
      customer_segment: segments[Math.floor(Math.random() * segments.length)],
      quantity: Math.floor(Math.random() * 50) + 1,
      amount: Math.floor(Math.random() * 1000) + 50,
      sale_date: date,
    });
  }

  return data;
}

// Run the demo
demo().catch((error) => {
  console.error('❌ Demo failed:', error);
  process.exit(1);
});
