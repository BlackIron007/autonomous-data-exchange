import type { Config } from "tailwindcss";

const config: Config = {
  content: ["./src/**/*.{ts,tsx}"],
  theme: {
    extend: {
      colors: {
        gt: {
          purpleDark: "#2b144d",
          purple: "#4f2d7f",
          purpleBright: "#a06dff",
          teal: "#00a4b3",
          canvas: "#f7f6f4",
          border: "#e0dcd7",
          white: "#ffffff",
          amber: "#ffc23d",
          coral: "#ff5149",
          slate: "#4b5563",
          ink: "#161326",
        },
      },
      fontFamily: {
        sans: ["var(--font-inter)", "Inter", "system-ui", "sans-serif"],
        mono: ["var(--font-jetbrains)", "JetBrains Mono", "monospace"],
      },
    },
  },
  plugins: [],
};

export default config;
