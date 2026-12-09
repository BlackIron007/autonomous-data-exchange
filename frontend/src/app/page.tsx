import { ErrorBoundary } from "@/components/studio/ErrorBoundary";
import { StudioWorkspace } from "@/components/studio/StudioWorkspace";

export default function StudioPage() {
  return (
    <ErrorBoundary>
      <StudioWorkspace />
    </ErrorBoundary>
  );
}
