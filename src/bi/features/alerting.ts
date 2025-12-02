import { OLAPQuery } from '../olap/types.js';
import { BIPlatform } from '../platform.js';

export type AlertCondition = 'gt' | 'gte' | 'lt' | 'lte' | 'eq' | 'ne';
export type AlertFrequency = 'realtime' | 'hourly' | 'daily' | 'weekly';

export interface Alert {
  id: string;
  name: string;
  description?: string;
  query: OLAPQuery;
  condition: {
    field: string;
    operator: AlertCondition;
    threshold: number;
  };
  frequency: AlertFrequency;
  enabled: boolean;
  recipients: string[];
  lastTriggered?: Date;
  lastChecked?: Date;
  createdAt: Date;
}

export interface AlertTrigger {
  alert: Alert;
  triggeredAt: Date;
  actualValue: number;
  message: string;
}

export class AlertingEngine {
  private alerts: Map<string, Alert> = new Map();
  private triggers: AlertTrigger[] = [];
  private platform: BIPlatform;
  private checkInterval?: NodeJS.Timeout;

  constructor(platform: BIPlatform) {
    this.platform = platform;
  }

  start(): void {
    // Check alerts every minute
    this.checkInterval = setInterval(() => {
      this.checkAlerts().catch(error => {
        console.error('[AlertingEngine] Error checking alerts:', error);
      });
    }, 60000);
    
    console.log('[AlertingEngine] Started');
  }

  stop(): void {
    if (this.checkInterval) {
      clearInterval(this.checkInterval);
      this.checkInterval = undefined;
    }
    console.log('[AlertingEngine] Stopped');
  }

  createAlert(alert: Omit<Alert, 'id' | 'createdAt'>): Alert {
    const id = this.generateId();
    const newAlert: Alert = {
      ...alert,
      id,
      createdAt: new Date(),
    };

    this.alerts.set(id, newAlert);
    console.log(`[AlertingEngine] Created alert: ${id}`);
    
    return newAlert;
  }

  updateAlert(id: string, updates: Partial<Alert>): Alert {
    const existing = this.alerts.get(id);
    if (!existing) {
      throw new Error(`Alert ${id} not found`);
    }

    const updated: Alert = {
      ...existing,
      ...updates,
      id, // Don't allow ID changes
      createdAt: existing.createdAt, // Don't allow createdAt changes
    };

    this.alerts.set(id, updated);
    console.log(`[AlertingEngine] Updated alert: ${id}`);
    
    return updated;
  }

  deleteAlert(id: string): void {
    if (!this.alerts.has(id)) {
      throw new Error(`Alert ${id} not found`);
    }
    this.alerts.delete(id);
    console.log(`[AlertingEngine] Deleted alert: ${id}`);
  }

  getAlert(id: string): Alert | undefined {
    return this.alerts.get(id);
  }

  listAlerts(): Alert[] {
    return Array.from(this.alerts.values());
  }

  getTriggers(alertId?: string): AlertTrigger[] {
    if (alertId) {
      return this.triggers.filter(t => t.alert.id === alertId);
    }
    return [...this.triggers];
  }

  async checkAlerts(): Promise<void> {
    const now = new Date();
    
    for (const alert of this.alerts.values()) {
      if (!alert.enabled) continue;

      // Check if we should run this alert based on frequency
      if (!this.shouldCheck(alert, now)) {
        continue;
      }

      try {
        const result = await this.platform.executeQuery(alert.query);
        alert.lastChecked = now;

        if (result.data.length === 0) continue;

        // Check condition
        const value = Number(result.data[0][alert.condition.field]);
        if (this.evaluateCondition(value, alert.condition.operator, alert.condition.threshold)) {
          // Alert triggered!
          const trigger: AlertTrigger = {
            alert,
            triggeredAt: now,
            actualValue: value,
            message: this.generateMessage(alert, value),
          };

          this.triggers.push(trigger);
          alert.lastTriggered = now;

          // Send notifications
          await this.sendNotifications(trigger);

          console.log(`[AlertingEngine] Alert triggered: ${alert.name} (${value} ${alert.condition.operator} ${alert.condition.threshold})`);
        }
      } catch (error: any) {
        console.error(`[AlertingEngine] Error checking alert ${alert.id}:`, error.message);
      }
    }
  }

  private shouldCheck(alert: Alert, now: Date): boolean {
    if (!alert.lastChecked) return true;

    const timeSinceLastCheck = now.getTime() - alert.lastChecked.getTime();
    
    switch (alert.frequency) {
      case 'realtime':
        return true;
      case 'hourly':
        return timeSinceLastCheck >= 60 * 60 * 1000;
      case 'daily':
        return timeSinceLastCheck >= 24 * 60 * 60 * 1000;
      case 'weekly':
        return timeSinceLastCheck >= 7 * 24 * 60 * 60 * 1000;
      default:
        return true;
    }
  }

  private evaluateCondition(value: number, operator: AlertCondition, threshold: number): boolean {
    switch (operator) {
      case 'gt':
        return value > threshold;
      case 'gte':
        return value >= threshold;
      case 'lt':
        return value < threshold;
      case 'lte':
        return value <= threshold;
      case 'eq':
        return value === threshold;
      case 'ne':
        return value !== threshold;
      default:
        return false;
    }
  }

  private generateMessage(alert: Alert, value: number): string {
    const operatorText: Record<AlertCondition, string> = {
      gt: 'greater than',
      gte: 'greater than or equal to',
      lt: 'less than',
      lte: 'less than or equal to',
      eq: 'equal to',
      ne: 'not equal to',
    };

    return `Alert "${alert.name}" triggered: ${alert.condition.field} is ${value}, which is ${operatorText[alert.condition.operator]} the threshold of ${alert.condition.threshold}`;
  }

  private async sendNotifications(trigger: AlertTrigger): Promise<void> {
    // In a real implementation, this would send emails, Slack messages, etc.
    console.log(`[AlertingEngine] Sending notifications to: ${trigger.alert.recipients.join(', ')}`);
    console.log(`[AlertingEngine] Message: ${trigger.message}`);
    
    // Simulate notification
    for (const recipient of trigger.alert.recipients) {
      console.log(`[AlertingEngine] ✉️  Notification sent to ${recipient}`);
    }
  }

  private generateId(): string {
    return `alert-${Date.now()}-${Math.random().toString(36).substring(2, 11)}`;
  }

  clearTriggers(alertId?: string): void {
    if (alertId) {
      this.triggers = this.triggers.filter(t => t.alert.id !== alertId);
    } else {
      this.triggers = [];
    }
  }
}
