import type { NextFunction, Request, Response } from 'express';
import type { MetricsService } from './metrics.service.js';

/**
 * Records count and duration of every HTTP request.
 * The route label uses the route pattern (/conversations/:id), not the real URL,
 * so each conversation id does not create a new time series.
 */
export function httpMetricsMiddleware(metrics: MetricsService) {
  return (req: Request, res: Response, next: NextFunction) => {
    const stop = metrics.httpDuration.startTimer();
    res.on('finish', () => {
      const routePath = (req.route as { path?: string } | undefined)?.path;
      const route = routePath ? `${req.baseUrl}${routePath}` : 'unmatched';
      if (route === '/metrics') return;
      stop({ method: req.method, route });
      metrics.httpRequests.inc({
        method: req.method,
        route,
        status: String(res.statusCode),
      });
    });
    next();
  };
}
