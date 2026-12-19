import js from "@eslint/js";
import tseslint from "typescript-eslint";
import reactHooks from "eslint-plugin-react-hooks";
import reactRefresh from "eslint-plugin-react-refresh";
import jsxA11y from "eslint-plugin-jsx-a11y";
import importX from "eslint-plugin-import-x";
import { createTypeScriptImportResolver } from "eslint-import-resolver-typescript";
import prettier from "eslint-config-prettier";
import globals from "globals";

export default tseslint.config(
  {
    ignores: [
      "dist",
      "node_modules",
      "src/api/generated.ts",
      "src/routeTree.gen.ts",
      "coverage",
      "*.config.js",
      "*.config.ts",
      "scripts/**",
    ],
  },
  js.configs.recommended,
  {
    // Pre-hydration bootstrap served from public/: classic script, browser globals.
    files: ["public/**/*.js"],
    languageOptions: { sourceType: "script", globals: { ...globals.browser } },
  },
  {
    files: ["src/**/*.{ts,tsx}", "tests/**/*.{ts,tsx}"],
    extends: [...tseslint.configs.recommendedTypeChecked],
    languageOptions: {
      parserOptions: {
        project: "./tsconfig.json",
        tsconfigRootDir: import.meta.dirname,
      },
      globals: { ...globals.browser, ...globals.node },
    },
    plugins: {
      "react-hooks": reactHooks,
      "react-refresh": reactRefresh,
      "jsx-a11y": jsxA11y,
      "import-x": importX,
    },
    settings: {
      "import-x/resolver-next": [
        createTypeScriptImportResolver({
          project: "./tsconfig.json",
          alwaysTryTypes: true,
        }),
      ],
    },
    rules: {
      ...reactHooks.configs.recommended.rules,
      ...jsxA11y.configs.recommended.rules,
      "react-refresh/only-export-components": [
        "warn",
        { allowConstantExport: true },
      ],
      "import-x/order": [
        "error",
        { "newlines-between": "always", alphabetize: { order: "asc" } },
      ],
      "import-x/no-cycle": "error",
      "import-x/no-restricted-paths": [
        "error",
        {
          basePath: import.meta.dirname,
          zones: [
            {
              target: "./src/lib",
              from: "./src",
              except: ["./lib"],
              message: "src/lib é folha: só importa src/lib.",
            },
            {
              target: "./src/i18n",
              from: "./src",
              except: ["./i18n"],
              message: "src/i18n só importa src/i18n.",
            },
            {
              target: "./src/theme",
              from: "./src",
              except: ["./theme"],
              message: "src/theme só importa src/theme.",
            },
            {
              target: "./src/auth",
              from: "./src",
              except: ["./auth", "./api", "./lib"],
              message: "src/auth só importa src/auth, src/api e src/lib.",
            },
            {
              target: "./src/api",
              from: "./src",
              except: [
                "./api",
                "./auth",
                "./lib",
                "./components/contact/leadSchema.ts",
              ],
              message: "src/api não importa páginas, tema nem i18n.",
            },
            {
              target: "./src/components",
              from: "./src/routes",
              message: "componentes não importam páginas (src/routes).",
            },
          ],
        },
      ],
      "@typescript-eslint/no-explicit-any": "error",
      "@typescript-eslint/consistent-type-imports": [
        "error",
        { prefer: "type-imports" },
      ],
      "@typescript-eslint/no-unused-vars": [
        "error",
        { argsIgnorePattern: "^_", varsIgnorePattern: "^_" },
      ],
    },
  },
  prettier,
);
