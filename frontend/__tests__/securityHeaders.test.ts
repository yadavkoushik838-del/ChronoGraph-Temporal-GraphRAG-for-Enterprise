import nextConfig, { buildSecurityHeaders } from "../next.config";

describe("Frontend security headers (SEC-03)", () => {
  const originalEnv = process.env.NEXT_PUBLIC_API_URL;
  const originalHsts = process.env.NEXT_PUBLIC_ENABLE_HSTS;

  afterEach(() => {
    if (originalEnv === undefined) {
      delete process.env.NEXT_PUBLIC_API_URL;
    } else {
      process.env.NEXT_PUBLIC_API_URL = originalEnv;
    }
    if (originalHsts === undefined) {
      delete process.env.NEXT_PUBLIC_ENABLE_HSTS;
    } else {
      process.env.NEXT_PUBLIC_ENABLE_HSTS = originalHsts;
    }
  });

  it("disables X-Powered-By header", () => {
    expect(nextConfig.poweredByHeader).toBe(false);
  });

  it("emits core baseline security headers on all routes", async () => {
    expect(typeof nextConfig.headers).toBe("function");
    const rules = await nextConfig.headers!();
    expect(rules.length).toBeGreaterThanOrEqual(1);
    const rootRule = rules.find((r) => r.source === "/(.*)");
    expect(rootRule).toBeDefined();
    const map = new Map(rootRule!.headers.map((h) => [h.key, h.value]));

    expect(map.get("X-Content-Type-Options")).toBe("nosniff");
    expect(map.get("X-Frame-Options")).toBe("DENY");
    expect(map.get("Referrer-Policy")).toBe("strict-origin-when-cross-origin");
    expect(map.get("Permissions-Policy")).toContain("camera=()");

    const csp = map.get("Content-Security-Policy") || "";
    expect(csp).toContain("default-src 'self'");
    expect(csp).toContain("frame-ancestors 'none'");
    expect(csp).toContain("object-src 'none'");
    expect(csp).toContain("connect-src 'self'");
  });

  it("enables HSTS in production when API URL uses HTTPS", () => {
    process.env.NEXT_PUBLIC_API_URL = "https://chronograph.example.com";
    const headers = buildSecurityHeaders(true);
    const map = new Map(headers.map((h) => [h.key, h.value]));

    expect(map.get("Strict-Transport-Security")).toBe(
      "max-age=31536000; includeSubDomains"
    );
    expect(map.get("Content-Security-Policy")).toContain(
      "https://chronograph.example.com"
    );
    expect(map.get("Content-Security-Policy")).not.toContain("'unsafe-eval'");
  });

  it("omits HSTS in non-HTTPS local development builds", () => {
    process.env.NEXT_PUBLIC_API_URL = "http://localhost:8000";
    delete process.env.NEXT_PUBLIC_ENABLE_HSTS;
    const headers = buildSecurityHeaders(false);
    const map = new Map(headers.map((h) => [h.key, h.value]));

    expect(map.has("Strict-Transport-Security")).toBe(false);
  });
});
