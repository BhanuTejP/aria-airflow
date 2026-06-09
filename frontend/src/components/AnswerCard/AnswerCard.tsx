import type { AssistantResponse } from '../../types/responses';
import { SummarySection } from './SummarySection';
import { EvidenceSection } from './EvidenceSection';
import { RecommendationsSection } from './RecommendationsSection';
import { SafeActionsSection } from './SafeActionsSection';
import { FollowUpQuestions } from './FollowUpQuestions';
import { CitationsSection } from './CitationsSection';
import { DebugSection } from './DebugSection';

interface Props {
  response: AssistantResponse;
  sessionId: string;
  onFollowUp: (q: string) => void;
  onConfirmAction: (token: string) => void;
}

export function AnswerCard({ response, sessionId, onFollowUp, onConfirmAction }: Props) {
  return (
    <div
      style={{ padding: '10px 12px', borderRadius: 6, background: 'var(--color-bg-secondary)' }}
    >
      <SummarySection
        summary={response.summary}
        answer={response.answer}
        confidence={response.confidence}
      />
      <EvidenceSection evidence={response.evidence} />
      <RecommendationsSection recommendations={response.recommendations} />
      <SafeActionsSection
        response={response}
        sessionId={sessionId}
        onConfirm={onConfirmAction}
      />
      <CitationsSection citations={response.citations} />
      <FollowUpQuestions questions={response.follow_up_questions} onAsk={onFollowUp} />
      <DebugSection debug={response.debug_metadata} />
    </div>
  );
}
