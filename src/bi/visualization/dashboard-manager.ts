import { Dashboard, Widget } from './types.js';
import fs from 'fs/promises';
import path from 'path';

export class DashboardManager {
  private dashboards: Map<string, Dashboard> = new Map();
  private persistencePath: string;

  constructor(persistencePath = './dashboards') {
    this.persistencePath = persistencePath;
  }

  async init(): Promise<void> {
    try {
      await fs.mkdir(this.persistencePath, { recursive: true });
      await this.loadDashboards();
    } catch (error) {
      console.error('[DashboardManager] Initialization error:', error);
    }
  }

  private async loadDashboards(): Promise<void> {
    try {
      const files = await fs.readdir(this.persistencePath);
      for (const file of files) {
        if (file.endsWith('.json')) {
          const filePath = path.join(this.persistencePath, file);
          const content = await fs.readFile(filePath, 'utf-8');
          const dashboard = JSON.parse(content) as Dashboard;
          this.dashboards.set(dashboard.id, dashboard);
        }
      }
      console.log(`[DashboardManager] Loaded ${this.dashboards.size} dashboards`);
    } catch (error) {
      console.error('[DashboardManager] Error loading dashboards:', error);
    }
  }

  async createDashboard(dashboard: Omit<Dashboard, 'id' | 'createdAt' | 'updatedAt'>): Promise<Dashboard> {
    const id = this.generateId();
    const now = new Date();
    
    const newDashboard: Dashboard = {
      ...dashboard,
      id,
      createdAt: now,
      updatedAt: now,
    };

    this.dashboards.set(id, newDashboard);
    await this.saveDashboard(newDashboard);
    
    console.log(`[DashboardManager] Created dashboard: ${id}`);
    return newDashboard;
  }

  async updateDashboard(id: string, updates: Partial<Dashboard>): Promise<Dashboard> {
    const existing = this.dashboards.get(id);
    if (!existing) {
      throw new Error(`Dashboard ${id} not found`);
    }

    const updated: Dashboard = {
      ...existing,
      ...updates,
      id, // Don't allow ID changes
      createdAt: existing.createdAt, // Don't allow createdAt changes
      updatedAt: new Date(),
    };

    this.dashboards.set(id, updated);
    await this.saveDashboard(updated);
    
    console.log(`[DashboardManager] Updated dashboard: ${id}`);
    return updated;
  }

  async deleteDashboard(id: string): Promise<void> {
    if (!this.dashboards.has(id)) {
      throw new Error(`Dashboard ${id} not found`);
    }

    this.dashboards.delete(id);
    
    try {
      const filePath = path.join(this.persistencePath, `${id}.json`);
      await fs.unlink(filePath);
      console.log(`[DashboardManager] Deleted dashboard: ${id}`);
    } catch (error) {
      console.error('[DashboardManager] Error deleting dashboard file:', error);
    }
  }

  getDashboard(id: string): Dashboard | undefined {
    return this.dashboards.get(id);
  }

  listDashboards(): Dashboard[] {
    return Array.from(this.dashboards.values()).sort((a, b) => {
      const aTime = a.updatedAt instanceof Date ? a.updatedAt.getTime() : new Date(a.updatedAt).getTime();
      const bTime = b.updatedAt instanceof Date ? b.updatedAt.getTime() : new Date(b.updatedAt).getTime();
      return bTime - aTime;
    });
  }

  async addWidget(dashboardId: string, widget: Omit<Widget, 'id'>): Promise<Widget> {
    const dashboard = this.dashboards.get(dashboardId);
    if (!dashboard) {
      throw new Error(`Dashboard ${dashboardId} not found`);
    }

    const newWidget: Widget = {
      ...widget,
      id: this.generateId(),
    };

    dashboard.widgets.push(newWidget);
    dashboard.updatedAt = new Date();
    
    await this.saveDashboard(dashboard);
    console.log(`[DashboardManager] Added widget to dashboard: ${dashboardId}`);
    
    return newWidget;
  }

  async updateWidget(dashboardId: string, widgetId: string, updates: Partial<Widget>): Promise<Widget> {
    const dashboard = this.dashboards.get(dashboardId);
    if (!dashboard) {
      throw new Error(`Dashboard ${dashboardId} not found`);
    }

    const widgetIndex = dashboard.widgets.findIndex(w => w.id === widgetId);
    if (widgetIndex === -1) {
      throw new Error(`Widget ${widgetId} not found`);
    }

    const updated: Widget = {
      ...dashboard.widgets[widgetIndex],
      ...updates,
      id: widgetId, // Don't allow ID changes
    };

    dashboard.widgets[widgetIndex] = updated;
    dashboard.updatedAt = new Date();
    
    await this.saveDashboard(dashboard);
    console.log(`[DashboardManager] Updated widget in dashboard: ${dashboardId}`);
    
    return updated;
  }

  async removeWidget(dashboardId: string, widgetId: string): Promise<void> {
    const dashboard = this.dashboards.get(dashboardId);
    if (!dashboard) {
      throw new Error(`Dashboard ${dashboardId} not found`);
    }

    dashboard.widgets = dashboard.widgets.filter(w => w.id !== widgetId);
    dashboard.updatedAt = new Date();
    
    await this.saveDashboard(dashboard);
    console.log(`[DashboardManager] Removed widget from dashboard: ${dashboardId}`);
  }

  private async saveDashboard(dashboard: Dashboard): Promise<void> {
    try {
      const filePath = path.join(this.persistencePath, `${dashboard.id}.json`);
      await fs.writeFile(filePath, JSON.stringify(dashboard, null, 2), 'utf-8');
    } catch (error) {
      console.error('[DashboardManager] Error saving dashboard:', error);
      throw error;
    }
  }

  private generateId(): string {
    return `${Date.now()}-${Math.random().toString(36).substring(2, 11)}`;
  }

  async exportDashboard(id: string): Promise<string> {
    const dashboard = this.dashboards.get(id);
    if (!dashboard) {
      throw new Error(`Dashboard ${id} not found`);
    }
    return JSON.stringify(dashboard, null, 2);
  }

  async importDashboard(json: string): Promise<Dashboard> {
    const data = JSON.parse(json);
    const newId = this.generateId();
    
    const dashboard: Dashboard = {
      ...data,
      id: newId,
      createdAt: new Date(),
      updatedAt: new Date(),
    };

    this.dashboards.set(newId, dashboard);
    await this.saveDashboard(dashboard);
    
    console.log(`[DashboardManager] Imported dashboard: ${newId}`);
    return dashboard;
  }
}
