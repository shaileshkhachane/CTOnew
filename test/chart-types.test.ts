import { describe, it, expect, beforeEach } from 'vitest';
import { ChartGenerator } from '../src/bi/visualization/chart-generator.js';
import { QueryResult } from '../src/bi/olap/types.js';
import { ChartConfig } from '../src/bi/visualization/types.js';

describe('ChartGenerator - New Chart Types', () => {
  let generator: ChartGenerator;

  beforeEach(() => {
    generator = new ChartGenerator();
  });

  it('should generate gauge chart data', () => {
    const result: QueryResult = {
      data: [{ total_sales: 50000 }],
      dimensions: [],
      measures: ['total_sales'],
      query: { cube: 'sales', measures: ['total_sales'] },
      executionTime: 0,
      cached: false,
      rowCount: 1,
    };

    const config: ChartConfig = {
      type: 'gauge',
      title: 'Total Sales KPI',
    };

    const chartData = generator.generateChartData(result, config);

    expect(chartData.labels).toHaveLength(1);
    expect(chartData.labels[0]).toBe('total_sales');
    expect(chartData.datasets).toHaveLength(1);
    expect(chartData.datasets[0].data).toHaveLength(1);
    expect(chartData.datasets[0].data[0]).toBe(50000);
  });

  it('should generate treemap chart data', () => {
    const result: QueryResult = {
      data: [
        { region: 'North', total_sales: 30000 },
        { region: 'South', total_sales: 25000 },
        { region: 'East', total_sales: 20000 },
        { region: 'West', total_sales: 15000 },
      ],
      dimensions: ['region'],
      measures: ['total_sales'],
      query: { cube: 'sales', dimensions: ['region'], measures: ['total_sales'] },
      executionTime: 0,
      cached: false,
      rowCount: 4,
    };

    const config: ChartConfig = {
      type: 'treemap',
      title: 'Sales by Region',
    };

    const chartData = generator.generateChartData(result, config);

    expect(chartData.labels).toHaveLength(4);
    expect(chartData.labels).toEqual(['North', 'South', 'East', 'West']);
    expect(chartData.datasets).toHaveLength(1);
    expect(chartData.datasets[0].data).toHaveLength(4);
    expect(chartData.datasets[0].data).toEqual([30000, 25000, 20000, 15000]);
  });

  it('should generate funnel chart data', () => {
    const result: QueryResult = {
      data: [
        { stage: 'Lead', count: 1000 },
        { stage: 'Qualified', count: 500 },
        { stage: 'Proposal', count: 200 },
        { stage: 'Closed', count: 100 },
      ],
      dimensions: ['stage'],
      measures: ['count'],
      query: { cube: 'sales', dimensions: ['stage'], measures: ['count'] },
      executionTime: 0,
      cached: false,
      rowCount: 4,
    };

    const config: ChartConfig = {
      type: 'funnel',
      title: 'Sales Funnel',
    };

    const chartData = generator.generateChartData(result, config);

    expect(chartData.labels).toHaveLength(4);
    // Funnel should sort by value descending
    expect(chartData.labels).toEqual(['Lead', 'Qualified', 'Proposal', 'Closed']);
    expect(chartData.datasets).toHaveLength(1);
    expect(chartData.datasets[0].data).toEqual([1000, 500, 200, 100]);
  });

  it('should handle empty data for gauge chart', () => {
    const result: QueryResult = {
      data: [],
      dimensions: [],
      measures: ['total_sales'],
      query: { cube: 'sales', measures: ['total_sales'] },
      executionTime: 0,
      cached: false,
      rowCount: 0,
    };

    const config: ChartConfig = {
      type: 'gauge',
    };

    const chartData = generator.generateChartData(result, config);

    expect(chartData.labels).toHaveLength(0);
    expect(chartData.datasets).toHaveLength(0);
  });

  it('should handle empty data for treemap chart', () => {
    const result: QueryResult = {
      data: [],
      dimensions: ['region'],
      measures: ['total_sales'],
      query: { cube: 'sales', dimensions: ['region'], measures: ['total_sales'] },
      executionTime: 0,
      cached: false,
      rowCount: 0,
    };

    const config: ChartConfig = {
      type: 'treemap',
    };

    const chartData = generator.generateChartData(result, config);

    expect(chartData.labels).toHaveLength(0);
    expect(chartData.datasets).toHaveLength(0);
  });

  it('should handle empty data for funnel chart', () => {
    const result: QueryResult = {
      data: [],
      dimensions: ['stage'],
      measures: ['count'],
      query: { cube: 'sales', dimensions: ['stage'], measures: ['count'] },
      executionTime: 0,
      cached: false,
      rowCount: 0,
    };

    const config: ChartConfig = {
      type: 'funnel',
    };

    const chartData = generator.generateChartData(result, config);

    expect(chartData.labels).toHaveLength(0);
    expect(chartData.datasets).toHaveLength(0);
  });
});
