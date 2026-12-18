import { defineConfig } from "tsup";

export default defineConfig({
  entry: {
    index: "src/index.ts",
    "directory-store": "src/directory-store.ts",
    s3: "src/s3.ts",
  },
  format: ["esm", "cjs"],
  dts: true,
  clean: true,
  // Shared code (StoreFullError, …) goes to one chunk in both formats, so
  // `instanceof` works across the entry points.
  splitting: true,
  // Optional peer dependency of pushq/s3; never bundled.
  external: ["@aws-sdk/client-s3"],
});
