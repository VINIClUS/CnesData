import type { Config } from "tailwindcss";
import animate from "tailwindcss-animate";

const token = (name: string) => `rgb(var(--nd-${name}) / <alpha-value>)`;

export default {
  darkMode: "class",
  content: ["./index.html", "./src/**/*.{ts,tsx}"],
  theme: {
    extend: {
      fontFamily: {
        sans: ["IBM Plex Sans", "system-ui", "sans-serif"],
        display: ["Manrope", "system-ui", "sans-serif"],
        mono: ["IBM Plex Mono", "ui-monospace", "monospace"],
      },
      colors: {
        nd: {
          bg: token("bg"),
          surface: token("surface"),
          "surface-alt": token("surface-alt"),
          subtle: token("subtle"),
          text: token("text"),
          muted: token("muted"),
          border: token("border"),
          control: token("control"),
          brand: token("brand"),
          "on-brand": token("on-brand"),
          success: token("success"),
          "success-bg": token("success-bg"),
          warning: token("warning"),
          "warning-bg": token("warning-bg"),
          danger: token("danger"),
          "danger-bg": token("danger-bg"),
          info: token("info"),
          "info-bg": token("info-bg"),
          teal: token("teal"),
          national: token("national"),
          copper: token("copper"),
          structural: token("structural"),
          "on-structural": token("on-structural"),
        },
        background: token("bg"),
        foreground: token("text"),
        card: token("surface"),
        primary: token("brand"),
        "primary-foreground": token("on-brand"),
        popover: token("surface"),
        "popover-foreground": token("text"),
        muted: token("subtle"),
        "muted-foreground": token("muted"),
        accent: token("subtle"),
        "accent-foreground": token("text"),
        destructive: token("danger"),
        "destructive-foreground": token("on-brand"),
        input: token("control"),
      },
      borderRadius: {
        lg: "var(--radius)",
        md: "calc(var(--radius) - 2px)",
        sm: "calc(var(--radius) - 4px)",
      },
    },
  },
  plugins: [animate],
} satisfies Config;
