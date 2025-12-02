import { ChartConfig, ChartData, Dataset, ColorScheme } from './types.js';
import { QueryResult } from '../olap/types.js';

export class ChartGenerator {
  private colorSchemes: Record<ColorScheme, string[]> = {
    default: ['#3498db', '#e74c3c', '#2ecc71', '#f39c12', '#9b59b6', '#1abc9c'],
    blue: ['#3498db', '#2980b9', '#5dade2', '#85c1e9', '#aed6f1', '#d6eaf8'],
    green: ['#2ecc71', '#27ae60', '#58d68d', '#82e0aa', '#abebc6', '#d5f4e6'],
    red: ['#e74c3c', '#c0392b', '#ec7063', '#f1948a', '#f5b7b1', '#fadbd8'],
    purple: ['#9b59b6', '#8e44ad', '#af7ac5', '#c39bd3', '#d7bde2', '#ebdef0'],
    rainbow: ['#e74c3c', '#f39c12', '#2ecc71', '#3498db', '#9b59b6', '#1abc9c'],
  };

  generateChartData(result: QueryResult, config: ChartConfig): ChartData {
    switch (config.type) {
      case 'bar':
      case 'line':
      case 'area':
        return this.generateCategoricalChart(result, config);
      case 'pie':
        return this.generatePieChart(result, config);
      case 'scatter':
        return this.generateScatterChart(result, config);
      case 'heatmap':
        return this.generateHeatmapData(result, config);
      case 'gauge':
        return this.generateGaugeData(result, config);
      case 'treemap':
        return this.generateTreemapData(result, config);
      case 'funnel':
        return this.generateFunnelData(result, config);
      default:
        return this.generateCategoricalChart(result, config);
    }
  }

  private generateCategoricalChart(result: QueryResult, config: ChartConfig): ChartData {
    if (result.data.length === 0) {
      return { labels: [], datasets: [] };
    }

    // Use first dimension as labels
    const dimensionField = result.dimensions[0];
    const labels = result.data.map(row => String(row[dimensionField]));

    // Create datasets for each measure
    const datasets: Dataset[] = result.measures.map((measure, index) => {
      const colors = this.getColors(config.colors, result.measures.length);
      const data = result.data.map(row => Number(row[measure]) || 0);

      return {
        label: measure,
        data,
        backgroundColor: config.type === 'line' ? 'transparent' : colors[index % colors.length],
        borderColor: colors[index % colors.length],
        borderWidth: config.type === 'line' ? 2 : 1,
      };
    });

    return { labels, datasets };
  }

  private generatePieChart(result: QueryResult, config: ChartConfig): ChartData {
    if (result.data.length === 0) {
      return { labels: [], datasets: [] };
    }

    const dimensionField = result.dimensions[0];
    const measureField = result.measures[0];
    
    const labels = result.data.map(row => String(row[dimensionField]));
    const data = result.data.map(row => Number(row[measureField]) || 0);
    const colors = this.getColors(config.colors, data.length);

    return {
      labels,
      datasets: [{
        label: measureField,
        data,
        backgroundColor: colors,
        borderColor: '#ffffff',
        borderWidth: 2,
      }],
    };
  }

  private generateScatterChart(result: QueryResult, config: ChartConfig): ChartData {
    if (result.data.length === 0 || result.measures.length < 2) {
      return { labels: [], datasets: [] };
    }

    const xField = result.measures[0];
    const yField = result.measures[1];
    const colors = this.getColors(config.colors, 1);

    const data = result.data.map(row => ({
      x: Number(row[xField]) || 0,
      y: Number(row[yField]) || 0,
    }));

    return {
      labels: [],
      datasets: [{
        label: `${xField} vs ${yField}`,
        data: data as any,
        backgroundColor: colors[0],
        borderColor: colors[0],
        borderWidth: 1,
      }],
    };
  }

  private generateHeatmapData(result: QueryResult, config: ChartConfig): ChartData {
    // Heatmap requires at least 2 dimensions and 1 measure
    if (result.dimensions.length < 2 || result.measures.length === 0) {
      return { labels: [], datasets: [] };
    }

    const xDimension = result.dimensions[0];
    const yDimension = result.dimensions[1];
    const measure = result.measures[0];

    // Get unique values for each dimension
    const xValues = [...new Set(result.data.map(row => String(row[xDimension])))];
    const yValues = [...new Set(result.data.map(row => String(row[yDimension])))];

    // Create 2D matrix
    const matrix: number[][] = [];
    for (const yVal of yValues) {
      const row: number[] = [];
      for (const xVal of xValues) {
        const cell = result.data.find(
          row => String(row[xDimension]) === xVal && String(row[yDimension]) === yVal
        );
        row.push(cell ? Number(cell[measure]) : 0);
      }
      matrix.push(row);
    }

    return {
      labels: xValues,
      datasets: yValues.map((yVal, index) => ({
        label: yVal,
        data: matrix[index],
        backgroundColor: this.getColors(config.colors, yValues.length)[index],
      })),
    };
  }

  private generateGaugeData(result: QueryResult, config: ChartConfig): ChartData {
    // Gauge shows a single value (typically from aggregation)
    if (result.data.length === 0 || result.measures.length === 0) {
      return { labels: [], datasets: [] };
    }

    const measure = result.measures[0];
    const value = Number(result.data[0][measure]) || 0;
    const colors = this.getColors(config.colors, 1);

    return {
      labels: [measure],
      datasets: [{
        label: measure,
        data: [value],
        backgroundColor: colors[0],
        borderColor: colors[0],
        borderWidth: 2,
      }],
    };
  }

  private generateTreemapData(result: QueryResult, config: ChartConfig): ChartData {
    // Treemap shows hierarchical data - dimensions represent hierarchy levels
    if (result.data.length === 0 || result.dimensions.length === 0) {
      return { labels: [], datasets: [] };
    }

    const dimension = result.dimensions[0];
    const measure = result.measures[0];
    
    const labels = result.data.map(row => String(row[dimension]));
    const data = result.data.map(row => Number(row[measure]) || 0);
    const colors = this.getColors(config.colors, data.length);

    return {
      labels,
      datasets: [{
        label: measure,
        data,
        backgroundColor: colors,
        borderColor: '#ffffff',
        borderWidth: 2,
      }],
    };
  }

  private generateFunnelData(result: QueryResult, config: ChartConfig): ChartData {
    // Funnel chart shows conversion/progression through stages
    if (result.data.length === 0) {
      return { labels: [], datasets: [] };
    }

    const dimension = result.dimensions[0];
    const measure = result.measures[0];
    
    // Sort data by measure value descending (typical funnel order)
    const sortedData = [...result.data].sort((a, b) => 
      (Number(b[measure]) || 0) - (Number(a[measure]) || 0)
    );

    const labels = sortedData.map(row => String(row[dimension]));
    const data = sortedData.map(row => Number(row[measure]) || 0);
    const colors = this.getColors(config.colors, data.length);

    return {
      labels,
      datasets: [{
        label: measure,
        data,
        backgroundColor: colors,
        borderColor: '#ffffff',
        borderWidth: 2,
      }],
    };
  }

  private getColors(colorScheme: ColorScheme | string[] | undefined, count: number): string[] {
    if (Array.isArray(colorScheme)) {
      return colorScheme;
    }

    const scheme = colorScheme || 'default';
    const colors = this.colorSchemes[scheme] || this.colorSchemes.default;

    // Repeat colors if we need more than available
    const result: string[] = [];
    for (let i = 0; i < count; i++) {
      result.push(colors[i % colors.length]);
    }

    return result;
  }

  /**
   * Generate HTML table
   */
  generateTable(result: QueryResult): string {
    let html = '<table class="bi-table">\n';
    
    // Header
    html += '  <thead>\n    <tr>\n';
    for (const dim of result.dimensions) {
      html += `      <th>${dim}</th>\n`;
    }
    for (const measure of result.measures) {
      html += `      <th>${measure}</th>\n`;
    }
    html += '    </tr>\n  </thead>\n';

    // Body
    html += '  <tbody>\n';
    for (const row of result.data) {
      html += '    <tr>\n';
      for (const dim of result.dimensions) {
        html += `      <td>${row[dim]}</td>\n`;
      }
      for (const measure of result.measures) {
        html += `      <td>${this.formatNumber(row[measure])}</td>\n`;
      }
      html += '    </tr>\n';
    }
    html += '  </tbody>\n';
    html += '</table>';

    return html;
  }

  /**
   * Generate pivot table
   */
  generatePivotTable(result: QueryResult, rowDimensions: string[], columnDimension: string, measure: string): string {
    if (!result.data.length) return '<table></table>';

    // Get unique column values
    const columnValues = [...new Set(result.data.map(row => String(row[columnDimension])))];
    
    // Group by row dimensions
    const groups = new Map<string, Record<string, any>[]>();
    for (const row of result.data) {
      const key = rowDimensions.map(dim => row[dim]).join('|');
      if (!groups.has(key)) {
        groups.set(key, []);
      }
      groups.get(key)!.push(row);
    }

    let html = '<table class="bi-pivot-table">\n';
    
    // Header
    html += '  <thead>\n    <tr>\n';
    for (const dim of rowDimensions) {
      html += `      <th>${dim}</th>\n`;
    }
    for (const col of columnValues) {
      html += `      <th>${col}</th>\n`;
    }
    html += `      <th>Total</th>\n`;
    html += '    </tr>\n  </thead>\n';

    // Body
    html += '  <tbody>\n';
    for (const [key, rows] of groups.entries()) {
      html += '    <tr>\n';
      
      // Row headers
      const keyParts = key.split('|');
      for (const part of keyParts) {
        html += `      <td>${part}</td>\n`;
      }
      
      // Data cells
      let rowTotal = 0;
      for (const col of columnValues) {
        const cell = rows.find(r => String(r[columnDimension]) === col);
        const value = cell ? Number(cell[measure]) : 0;
        rowTotal += value;
        html += `      <td>${this.formatNumber(value)}</td>\n`;
      }
      
      html += `      <td><strong>${this.formatNumber(rowTotal)}</strong></td>\n`;
      html += '    </tr>\n';
    }
    html += '  </tbody>\n';
    html += '</table>';

    return html;
  }

  private formatNumber(value: any): string {
    const num = Number(value);
    if (isNaN(num)) return String(value);
    
    if (Number.isInteger(num)) {
      return num.toLocaleString();
    }
    return num.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  }

  /**
   * Generate Chart.js configuration
   */
  generateChartJSConfig(data: ChartData, config: ChartConfig): any {
    const chartType = config.type === 'area' ? 'line' : config.type;
    
    return {
      type: chartType,
      data,
      options: {
        responsive: true,
        maintainAspectRatio: false,
        plugins: {
          title: {
            display: !!config.title,
            text: config.title || '',
          },
          legend: {
            display: config.legend?.show !== false,
            position: config.legend?.position || 'top',
          },
        },
        scales: config.type !== 'pie' ? {
          x: {
            title: {
              display: !!config.xAxis?.label,
              text: config.xAxis?.label || '',
            },
            type: config.xAxis?.scale || 'linear',
          },
          y: {
            title: {
              display: !!config.yAxis?.label,
              text: config.yAxis?.label || '',
            },
            type: config.yAxis?.scale || 'linear',
            min: config.yAxis?.min,
            max: config.yAxis?.max,
          },
        } : undefined,
      },
    };
  }
}
