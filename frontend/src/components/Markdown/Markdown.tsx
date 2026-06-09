import ReactMarkdown from 'react-markdown';
import type { Components } from 'react-markdown';

const BASE_SIZE = 13;

const components: Components = {
  p: ({ children }) => (
    <p style={{ margin: '0 0 6px', fontSize: BASE_SIZE, lineHeight: 1.6 }}>{children}</p>
  ),
  ul: ({ children }) => (
    <ul style={{ margin: '4px 0 6px', paddingLeft: 18, fontSize: BASE_SIZE }}>{children}</ul>
  ),
  ol: ({ children }) => (
    <ol style={{ margin: '4px 0 6px', paddingLeft: 18, fontSize: BASE_SIZE }}>{children}</ol>
  ),
  li: ({ children }) => (
    <li style={{ marginBottom: 3, lineHeight: 1.5 }}>{children}</li>
  ),
  strong: ({ children }) => <strong style={{ fontWeight: 600 }}>{children}</strong>,
  em: ({ children }) => <em>{children}</em>,
  code: ({ children }) => (
    <code
      style={{
        background: 'var(--color-border)',
        padding: '1px 5px',
        borderRadius: 3,
        fontFamily: 'ui-monospace, Cascadia Code, monospace',
        fontSize: BASE_SIZE - 1,
      }}
    >
      {children}
    </code>
  ),
  table: ({ children }) => (
    <table
      style={{
        borderCollapse: 'collapse',
        width: '100%',
        fontSize: BASE_SIZE,
        margin: '6px 0',
      }}
    >
      {children}
    </table>
  ),
  th: ({ children }) => (
    <th
      style={{
        textAlign: 'left',
        padding: '4px 8px',
        borderBottom: '2px solid var(--color-border)',
        fontWeight: 600,
        whiteSpace: 'nowrap',
      }}
    >
      {children}
    </th>
  ),
  td: ({ children }) => (
    <td
      style={{
        padding: '3px 8px',
        borderBottom: '1px solid var(--color-border)',
        verticalAlign: 'top',
      }}
    >
      {children}
    </td>
  ),
  a: ({ href, children }) => (
    <a
      href={href}
      onClick={e => {
        e.preventDefault();
        // ARIA runs inside an Airflow iframe — use window.top to break out
        // so the DAG page opens in a new tab from the parent window context.
        window.top?.open(href, '_blank');
      }}
      style={{ color: 'var(--color-link)', textDecoration: 'underline', cursor: 'pointer' }}
    >
      {children}
    </a>
  ),
};

interface Props {
  children: string;
}

export function Markdown({ children }: Props) {
  return <ReactMarkdown components={components}>{children}</ReactMarkdown>;
}
