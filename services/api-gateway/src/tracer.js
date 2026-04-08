'use strict';

/**
 * This file MUST be required before anything else in the service entry point.
 * The SDK patches Node.js core modules (http, https, etc.) at startup so that
 * all subsequent requires are automatically instrumented.
 */

const { NodeSDK } = require('@opentelemetry/sdk-node');
const { getNodeAutoInstrumentations } = require('@opentelemetry/auto-instrumentations-node');
const { OTLPTraceExporter } = require('@opentelemetry/exporter-trace-otlp-http');
const { Resource } = require('@opentelemetry/resources');

const sdk = new NodeSDK({
  resource: new Resource({
    // 'service.name' is the canonical OTel attribute — this is what Jaeger shows
    'service.name': process.env.OTEL_SERVICE_NAME || 'unknown-service',
    'service.version': '1.0.0',
    'deployment.environment': process.env.NODE_ENV || 'development',
  }),
  traceExporter: new OTLPTraceExporter({
    // Jaeger (and most backends) accept OTLP over HTTP at /v1/traces
    url: `${process.env.OTEL_EXPORTER_OTLP_ENDPOINT || 'http://localhost:4318'}/v1/traces`,
  }),
  instrumentations: [
    getNodeAutoInstrumentations({
      // fs instrumentation is very noisy and rarely useful
      '@opentelemetry/instrumentation-fs': { enabled: false },
    }),
  ],
});

sdk.start();

// Flush remaining spans before the process exits
process.on('SIGTERM', () => {
  sdk.shutdown().catch((err) => console.error('OTel shutdown error', err));
});
