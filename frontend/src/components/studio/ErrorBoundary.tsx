"use client";

import React from "react";
import { AlertTriangle, RotateCcw } from "lucide-react";

interface ErrorBoundaryState {
  hasError: boolean;
  errorMessage: string;
}

export class ErrorBoundary extends React.Component<
  { children: React.ReactNode },
  ErrorBoundaryState
> {
  constructor(props: { children: React.ReactNode }) {
    super(props);
    this.state = { hasError: false, errorMessage: "" };
  }

  static getDerivedStateFromError(error: unknown): ErrorBoundaryState {
    const msg =
      error instanceof Error
        ? error.message
        : "An unexpected display error occurred in the workspace.";
    return { hasError: true, errorMessage: msg };
  }

  private handleReload = () => {
    this.setState({ hasError: false, errorMessage: "" });
    if (typeof window !== "undefined") {
      window.location.reload();
    }
  };

  render() {
    if (this.state.hasError) {
      return (
        <div
          className="min-h-screen bg-gt-canvas flex items-center justify-center p-6"
          data-testid="workspace-error-boundary"
        >
          <div className="max-w-md w-full bg-gt-white border border-gt-border rounded-xl p-8 text-center space-y-5">
            <div className="w-12 h-12 rounded-full bg-red-50 border border-red-200 text-gt-coral flex items-center justify-center mx-auto">
              <AlertTriangle className="w-6 h-6" strokeWidth={1.5} />
            </div>
            <div className="space-y-1.5">
              <p className="text-xs font-semibold tracking-wide uppercase text-gt-purple">
                Grant Thornton Bharat LLP
              </p>
              <h1 className="text-xl font-semibold text-gt-ink">Something went wrong</h1>
              <p className="text-sm text-gt-slate">
                We encountered an unexpected problem rendering this step. Your server workspace is
                safe.
              </p>
            </div>
            {this.state.errorMessage && (
              <details className="text-left text-xs text-gt-slate bg-gt-canvas rounded-lg border border-gt-border p-3">
                <summary className="cursor-pointer font-medium text-gt-ink">
                  Show technical details
                </summary>
                <p className="mt-2 font-mono break-words">{this.state.errorMessage}</p>
              </details>
            )}
            <button
              type="button"
              onClick={this.handleReload}
              data-testid="reload-workspace-btn"
              className="inline-flex items-center justify-center gap-2 px-5 py-2.5 rounded-lg bg-gt-purple hover:bg-gt-purpleDark text-white text-sm font-medium transition-colors"
            >
              <RotateCcw className="w-4 h-4" strokeWidth={1.5} />
              Reload workspace
            </button>
          </div>
        </div>
      );
    }
    return this.props.children;
  }
}
