import { useEffect, useState, useRef, useCallback } from 'react';
import type { ModelOption } from '../../types/models';
import './ModelSelector.css';

interface ModelSelectorProps {
  models: ModelOption[];
  defaultModel: string;
  loading: boolean;
  onChange: (model: string) => void;
  dropUp?: boolean;
}

export function ModelSelector({ models, defaultModel, loading, onChange, dropUp = false }: ModelSelectorProps) {
  // What's committed/selected — shown in the field when closed
  const [selectedLabel, setSelectedLabel] = useState('');
  const [selectedId, setSelectedId] = useState('');
  // What the user is actively typing to filter
  const [filterQuery, setFilterQuery] = useState<string | null>(null);
  const [open, setOpen] = useState(false);
  const [highlighted, setHighlighted] = useState(0);
  const containerRef = useRef<HTMLDivElement>(null);
  const inputRef = useRef<HTMLInputElement>(null);

  // Set default once models load
  useEffect(() => {
    if (defaultModel && !selectedId) {
      const match = models.find((m) => m.id === defaultModel);
      const label = match ? match.label : defaultModel;
      setSelectedLabel(label);
      setSelectedId(defaultModel);
      onChange(defaultModel);
    }
  }, [defaultModel, models]);

  const filtered =
    filterQuery !== null && filterQuery.trim() !== ''
      ? models.filter(
          (m) =>
            m.label.toLowerCase().includes(filterQuery.toLowerCase()) ||
            m.id.toLowerCase().includes(filterQuery.toLowerCase()),
        )
      : models;

  const commit = useCallback(
    (m: ModelOption) => {
      setSelectedLabel(m.label);
      setSelectedId(m.id);
      onChange(m.id);
      setFilterQuery(null);
      setOpen(false);
      setHighlighted(0);
    },
    [onChange],
  );

  const handleFocus = () => {
    setFilterQuery(null); // clear any previous filter → show all options
    setHighlighted(0);
    setOpen(true);
  };

  const handleInput = (val: string) => {
    setFilterQuery(val);
    setHighlighted(0);
    setOpen(true);
    // If user clears the field we keep selectedId; if they type something new use it as custom
    if (val.trim()) onChange(val.trim());
    else onChange(selectedId);
  };

  const handleBlur = () => {
    // Read directly from the DOM input to avoid stale React state: the outside-click
    // mousedown handler calls setFilterQuery(null), which React 18 can flush before
    // this blur handler runs, making filterQuery appear null even though the user
    // had typed a custom model name.
    const trimmed = (inputRef.current?.value ?? '').trim();
    if (trimmed && trimmed !== selectedLabel) {
      const exact = models.find(
        (m) => m.id === trimmed || m.label.toLowerCase() === trimmed.toLowerCase(),
      );
      if (exact) {
        commit(exact);
      } else {
        setSelectedLabel(trimmed);
        setSelectedId(trimmed);
        onChange(trimmed);
        setFilterQuery(null);
      }
    } else {
      setFilterQuery(null);
    }
  };

  const handleKeyDown = (e: React.KeyboardEvent) => {
    if (!open) {
      if (e.key === 'ArrowDown' || e.key === 'Enter') { setOpen(true); setHighlighted(0); }
      return;
    }
    if (e.key === 'ArrowDown') {
      e.preventDefault();
      setHighlighted((h) => Math.min(h + 1, filtered.length - 1));
    } else if (e.key === 'ArrowUp') {
      e.preventDefault();
      setHighlighted((h) => Math.max(h - 1, 0));
    } else if (e.key === 'Enter') {
      if (filtered[highlighted]) {
        commit(filtered[highlighted]);
      } else {
        const typed = (inputRef.current?.value ?? filterQuery ?? '').trim();
        if (typed) {
          setSelectedLabel(typed);
          setSelectedId(typed);
          onChange(typed);
          setFilterQuery(null);
        }
        setOpen(false);
      }
    } else if (e.key === 'Escape') {
      setFilterQuery(null);
      setOpen(false);
    }
  };

  // Close on outside click
  useEffect(() => {
    const handler = (e: MouseEvent) => {
      if (containerRef.current && !containerRef.current.contains(e.target as Node)) {
        setOpen(false);
        setFilterQuery(null);
      }
    };
    document.addEventListener('mousedown', handler);
    return () => document.removeEventListener('mousedown', handler);
  }, []);

  // Display value: while typing show the query; otherwise show selected label
  const displayValue = filterQuery !== null ? filterQuery : selectedLabel;

  if (loading) {
    return (
      <div className="ms-combobox ms-combobox--disabled">
        <div className="ms-combobox__field">
          <input className="ms-combobox__input" disabled placeholder="Loading models…" />
          <span className="ms-combobox__chevron" aria-hidden>▾</span>
        </div>
      </div>
    );
  }

  return (
    <div className={`ms-combobox${dropUp ? ' ms-combobox--drop-up' : ''}`} ref={containerRef}>
      <div className="ms-combobox__field" onClick={() => inputRef.current?.focus()}>
        <input
          ref={inputRef}
          className="ms-combobox__input"
          type="text"
          value={displayValue}
          placeholder="Select or type model…"
          onChange={(e) => handleInput(e.target.value)}
          onFocus={handleFocus}
          onBlur={handleBlur}
          onKeyDown={handleKeyDown}
          autoComplete="off"
          spellCheck={false}
          aria-haspopup="listbox"
          aria-expanded={open}
        />
        <span
          className={`ms-combobox__chevron${open ? ' ms-combobox__chevron--open' : ''}`}
          aria-hidden
          onMouseDown={(e) => {
            e.preventDefault();
            if (open) { setOpen(false); setFilterQuery(null); }
            else { inputRef.current?.focus(); }
          }}
        >
          ▾
        </span>
      </div>

      {open && (
        <ul className="ms-combobox__dropdown" role="listbox">
          {filtered.length === 0 ? (
            <li className="ms-combobox__empty">
              Press Enter to use &ldquo;{filterQuery}&rdquo; as a custom model
            </li>
          ) : (
            filtered.map((m, i) => (
              <li
                key={m.id}
                role="option"
                aria-selected={i === highlighted}
                className={`ms-combobox__option${i === highlighted ? ' ms-combobox__option--active' : ''}`}
                onMouseDown={(e) => { e.preventDefault(); commit(m); }}
                onMouseEnter={() => setHighlighted(i)}
              >
                <span className="ms-combobox__option-label">{m.label}</span>
                <span className="ms-combobox__option-id">{m.id}</span>
              </li>
            ))
          )}
        </ul>
      )}
    </div>
  );
}
