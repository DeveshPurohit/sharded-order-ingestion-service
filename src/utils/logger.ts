import pino from 'pino';

export function createLogger(level = process.env.LOG_LEVEL ?? 'info') {
  const isDev = process.env.NODE_ENV === 'development';

  return pino({
    level,
    redact: {
      paths: [
        'req.headers.authorization',
        'req.headers.cookie',
        '*.password',
        '*.token',
        '*.connectionString',
      ],
      remove: true,
    },
    ...(isDev && process.env.PINO_PRETTY === 'true'
      ? {
          transport: {
            target: 'pino-pretty',
            options: { colorize: true, translateTime: 'SYS:standard' },
          },
        }
      : {}),
  });
}

export const logger = createLogger();

