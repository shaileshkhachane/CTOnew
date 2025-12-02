import { QueryResult } from '../olap/types.js';
import fs from 'fs/promises';

export type ExportFormat = 'csv' | 'json' | 'html' | 'markdown';

export class ExportEngine {
  /**
   * Export query result to CSV
   */
  async toCSV(result: QueryResult, filename?: string): Promise<string> {
    const headers = [...result.dimensions, ...result.measures];
    const rows: string[] = [headers.join(',')];

    for (const row of result.data) {
      const values = headers.map(header => {
        const value = row[header];
        // Escape commas and quotes
        if (typeof value === 'string' && (value.includes(',') || value.includes('"'))) {
          return `"${value.replace(/"/g, '""')}"`;
        }
        return value;
      });
      rows.push(values.join(','));
    }

    const csv = rows.join('\n');

    if (filename) {
      await fs.writeFile(filename, csv, 'utf-8');
      console.log(`[ExportEngine] Exported to CSV: ${filename}`);
    }

    return csv;
  }

  /**
   * Export query result to JSON
   */
  async toJSON(result: QueryResult, filename?: string, pretty = true): Promise<string> {
    const json = JSON.stringify(result, null, pretty ? 2 : 0);

    if (filename) {
      await fs.writeFile(filename, json, 'utf-8');
      console.log(`[ExportEngine] Exported to JSON: ${filename}`);
    }

    return json;
  }

  /**
   * Export query result to HTML table
   */
  async toHTML(result: QueryResult, filename?: string, title?: string): Promise<string> {
    let html = '<!DOCTYPE html>\n<html lang="en">\n<head>\n';
    html += '  <meta charset="UTF-8">\n';
    html += '  <meta name="viewport" content="width=device-width, initial-scale=1.0">\n';
    html += `  <title>${title || 'Query Result'}</title>\n`;
    html += '  <style>\n';
    html += '    body { font-family: Arial, sans-serif; margin: 20px; }\n';
    html += '    table { border-collapse: collapse; width: 100%; }\n';
    html += '    th, td { border: 1px solid #ddd; padding: 8px; text-align: left; }\n';
    html += '    th { background-color: #4CAF50; color: white; }\n';
    html += '    tr:nth-child(even) { background-color: #f2f2f2; }\n';
    html += '    .meta { color: #666; font-size: 12px; margin-bottom: 20px; }\n';
    html += '  </style>\n';
    html += '</head>\n<body>\n';

    if (title) {
      html += `  <h1>${title}</h1>\n`;
    }

    html += '  <div class="meta">\n';
    html += `    <p>Total Rows: ${result.totalRows} | Execution Time: ${result.executionTime}ms | Cached: ${result.cached}</p>\n`;
    html += '  </div>\n';

    html += '  <table>\n';
    html += '    <thead>\n      <tr>\n';

    // Headers
    for (const dim of result.dimensions) {
      html += `        <th>${dim}</th>\n`;
    }
    for (const measure of result.measures) {
      html += `        <th>${measure}</th>\n`;
    }

    html += '      </tr>\n    </thead>\n';
    html += '    <tbody>\n';

    // Data rows
    for (const row of result.data) {
      html += '      <tr>\n';
      for (const dim of result.dimensions) {
        html += `        <td>${row[dim]}</td>\n`;
      }
      for (const measure of result.measures) {
        const value = typeof row[measure] === 'number' 
          ? row[measure].toLocaleString() 
          : row[measure];
        html += `        <td>${value}</td>\n`;
      }
      html += '      </tr>\n';
    }

    html += '    </tbody>\n';
    html += '  </table>\n';
    html += '</body>\n</html>';

    if (filename) {
      await fs.writeFile(filename, html, 'utf-8');
      console.log(`[ExportEngine] Exported to HTML: ${filename}`);
    }

    return html;
  }

  /**
   * Export query result to Markdown
   */
  async toMarkdown(result: QueryResult, filename?: string): Promise<string> {
    const headers = [...result.dimensions, ...result.measures];
    let md = '| ' + headers.join(' | ') + ' |\n';
    md += '| ' + headers.map(() => '---').join(' | ') + ' |\n';

    for (const row of result.data) {
      const values = headers.map(header => {
        const value = row[header];
        return typeof value === 'number' ? value.toLocaleString() : value;
      });
      md += '| ' + values.join(' | ') + ' |\n';
    }

    md += '\n---\n\n';
    md += `**Total Rows:** ${result.totalRows}  \n`;
    md += `**Execution Time:** ${result.executionTime}ms  \n`;
    md += `**Cached:** ${result.cached}  \n`;

    if (filename) {
      await fs.writeFile(filename, md, 'utf-8');
      console.log(`[ExportEngine] Exported to Markdown: ${filename}`);
    }

    return md;
  }

  /**
   * Export query result to Excel-compatible XML format
   */
  async toExcel(result: QueryResult, filename?: string): Promise<string> {
    // Simplified Excel XML format
    let xml = '<?xml version="1.0"?>\n';
    xml += '<?mso-application progid="Excel.Sheet"?>\n';
    xml += '<Workbook xmlns="urn:schemas-microsoft-com:office:spreadsheet"\n';
    xml += '          xmlns:ss="urn:schemas-microsoft-com:office:spreadsheet">\n';
    xml += '  <Worksheet ss:Name="QueryResult">\n';
    xml += '    <Table>\n';

    // Header row
    xml += '      <Row>\n';
    const headers = [...result.dimensions, ...result.measures];
    for (const header of headers) {
      xml += `        <Cell><Data ss:Type="String">${header}</Data></Cell>\n`;
    }
    xml += '      </Row>\n';

    // Data rows
    for (const row of result.data) {
      xml += '      <Row>\n';
      for (const header of headers) {
        const value = row[header];
        const type = typeof value === 'number' ? 'Number' : 'String';
        xml += `        <Cell><Data ss:Type="${type}">${value}</Data></Cell>\n`;
      }
      xml += '      </Row>\n';
    }

    xml += '    </Table>\n';
    xml += '  </Worksheet>\n';
    xml += '</Workbook>';

    if (filename) {
      await fs.writeFile(filename, xml, 'utf-8');
      console.log(`[ExportEngine] Exported to Excel: ${filename}`);
    }

    return xml;
  }

  /**
   * Export dashboard to JSON
   */
  async exportDashboard(dashboard: any, filename?: string): Promise<string> {
    const json = JSON.stringify(dashboard, null, 2);

    if (filename) {
      await fs.writeFile(filename, json, 'utf-8');
      console.log(`[ExportEngine] Exported dashboard: ${filename}`);
    }

    return json;
  }

  /**
   * Generate a summary report
   */
  generateReport(results: { title: string; result: QueryResult }[]): string {
    let report = '# Business Intelligence Report\n\n';
    report += `Generated: ${new Date().toISOString()}\n\n`;
    report += '---\n\n';

    for (const { title, result } of results) {
      report += `## ${title}\n\n`;
      report += `**Total Rows:** ${result.totalRows}  \n`;
      report += `**Execution Time:** ${result.executionTime}ms  \n\n`;

      // Add summary statistics
      if (result.data.length > 0 && result.measures.length > 0) {
        report += '### Summary Statistics\n\n';
        for (const measure of result.measures) {
          const values = result.data.map(row => Number(row[measure])).filter(v => !isNaN(v));
          if (values.length > 0) {
            const sum = values.reduce((a, b) => a + b, 0);
            const avg = sum / values.length;
            const min = Math.min(...values);
            const max = Math.max(...values);

            report += `**${measure}:**\n`;
            report += `- Total: ${sum.toLocaleString()}\n`;
            report += `- Average: ${avg.toLocaleString()}\n`;
            report += `- Min: ${min.toLocaleString()}\n`;
            report += `- Max: ${max.toLocaleString()}\n\n`;
          }
        }
      }

      report += '---\n\n';
    }

    return report;
  }
}
