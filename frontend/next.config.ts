import type { NextConfig } from 'next';

function resolveApiOrigin(): string {
  const raw = process.env.NEXT_PUBLIC_API_URL || 'http://localhost:8000';
  try {
    return new URL(raw).origin;
  } catch {
    return 'http://localhost:8000';
  }
}

export function buildSecurityHeaders(isProd: boolean = process.env.NODE_ENV === 'production') {
  const apiOrigin = resolveApiOrigin();
  const isHttpsApi = apiOrigin.startsWith('https://');
  const connectSources = Array.from(new Set(["'self'", apiOrigin]));
  const scriptSrc = isProd
    ? "script-src 'self' 'unsafe-inline'"
    : "script-src 'self' 'unsafe-inline' 'unsafe-eval'";

  const cspDirectives = [
    "default-src 'self'",
    scriptSrc,
    "style-src 'self' 'unsafe-inline' https://fonts.googleapis.com",
    "img-src 'self' data: blob:",
    "font-src 'self' data: https://fonts.gstatic.com",
    `connect-src ${connectSources.join(' ')}`,
    "frame-ancestors 'none'",
    "base-uri 'self'",
    "form-action 'self'",
    "object-src 'none'",
  ];

  const headers = [
    { key: 'Content-Security-Policy', value: cspDirectives.join('; ') },
    { key: 'X-Content-Type-Options', value: 'nosniff' },
    { key: 'Referrer-Policy', value: 'strict-origin-when-cross-origin' },
    { key: 'Permissions-Policy', value: 'camera=(), microphone=(), geolocation=(), interest-cohort=()' },
    { key: 'X-Frame-Options', value: 'DENY' },
  ];

  if (isProd && (isHttpsApi || process.env.NEXT_PUBLIC_ENABLE_HSTS === 'true')) {
    headers.push({
      key: 'Strict-Transport-Security',
      value: 'max-age=31536000; includeSubDomains',
    });
  }

  return headers;
}

const nextConfig: NextConfig = {
  output: 'standalone',
  poweredByHeader: false,
  async headers() {
    return [
      {
        source: '/(.*)',
        headers: buildSecurityHeaders(),
      },
    ];
  },
};

export default nextConfig;
