import { createServer } from 'http';
import { register } from './metrics';

const PORT = parseInt(process.env.METRICS_PORT ?? '9093', 10);

export function startMetricsServer(port: number = PORT): void {
  const server = createServer(async (_req, res) => {
    if (_req.url === '/metrics') {
      res.setHeader('Content-Type', register.contentType);
      res.end(await register.metrics());
    } else {
      res.statusCode = 404;
      res.end('Not found');
    }
  });

  server.listen(port, () => {
    console.log(`Metrics server listening on http://localhost:${port}/metrics`);
  });
}
