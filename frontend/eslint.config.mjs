import { defineConfig, globalIgnores } from "eslint/config";
import nextVitals from "eslint-config-next/core-web-vitals";
import nextTs from "eslint-config-next/typescript";

const compatNextVitals = nextVitals.map((cfg) => {
  if (!cfg.plugins?.["react-hooks"]) return cfg;
  return {
    ...cfg,
    rules: {
      ...cfg.rules,
      // Newly introduced in eslint-config-next@16 (React Compiler checks).
      // Keep visible as warnings during the Next.js 16 migration so existing
      // data-fetching/prop-sync effects can be refactored incrementally.
      "react-hooks/set-state-in-effect": "warn",
      "react-hooks/purity": "warn",
    },
  };
});

export default defineConfig([
  ...compatNextVitals,
  ...nextTs,
  globalIgnores([".next/**", "out/**", "build/**", "next-env.d.ts"]),
]);
