import type { FinancialControl } from "@/types/studio";

interface Props {
  controls: FinancialControl[];
  fields: string[];
  onChange: (controls: FinancialControl[]) => void;
}

const input = "block rounded border border-gt-border bg-white px-2 py-1.5 mt-1 max-w-full";

export function FinancialControls({ controls, fields, onChange }: Props) {
  const change = (index: number, patch: Partial<FinancialControl>) =>
    onChange(controls.map((control, i) => i === index ? { ...control, ...patch } : control));

  return (
    <details className="rounded-lg border border-gt-border bg-white p-3 text-xs text-gt-ink">
      <summary className="cursor-pointer font-semibold text-gt-purple">
        Financial verification ({controls.length})
      </summary>
      <p className="mt-2 text-gt-slate">
        Check each delivered amount and totals by currency. Choose mapped text fields.
        Use a fixed currency only when the destination has no currency column.
        No exchange rates or rounding apply.
      </p>
      {controls.map((control, index) => (
        <fieldset key={index} className="flex flex-wrap items-end gap-3 border-t mt-3 pt-3">
          <legend className="sr-only">Amount check {index + 1}</legend>
          <label>Amount field
            <select className={input} value={control.amount_field}
              onChange={e => change(index, { amount_field: e.target.value })}>
              <option value="">Choose a field</option>
              {fields.map(name => <option key={name}>{name}</option>)}
            </select>
          </label>
          {(["precision", "scale"] as const).map(key => (
            <label key={key}>{key === "precision" ? "Precision" : "Scale"}
              <input className={input + " w-24"} type="number" min={key === "scale" ? 0 : 1}
                max={38} step={1} value={control[key] < 0 ? "" : control[key]}
                onChange={e => change(index, { [key]: e.target.value === "" ? -1 : Number(e.target.value) })} />
            </label>
          ))}
          <label>Currency source
            <select className={input} value={control.fixed_currency != null ? "fixed" : "field"}
              onChange={e => change(index, e.target.value === "fixed"
                ? { currency_field: null, fixed_currency: "" }
                : { fixed_currency: null, currency_field: "" })}>
              <option value="field">Mapped field</option>
              <option value="fixed">Fixed assumption</option>
            </select>
          </label>
          {control.fixed_currency != null ? (
            <label>Fixed currency
              <input className={input + " w-24"} maxLength={3} placeholder="USD"
                value={control.fixed_currency}
                onChange={e => change(index, { fixed_currency: e.target.value.toUpperCase() })} />
            </label>
          ) : (
            <label>Currency field
              <select className={input} value={control.currency_field ?? ""}
                onChange={e => change(index, { currency_field: e.target.value })}>
                <option value="">Choose a field</option>
                {fields.filter(name => name !== control.amount_field)
                  .map(name => <option key={name}>{name}</option>)}
              </select>
            </label>
          )}
          <button type="button" className="py-1.5 text-gt-purple"
            onClick={() => onChange(controls.filter((_, i) => i !== index))}>
            Remove check
          </button>
        </fieldset>
      ))}
      <button type="button" className="mt-3 font-semibold text-gt-purple"
        onClick={() => onChange([...controls, {
          amount_field: "", precision: -1, scale: -1, currency_field: "",
        }])}>
        Add amount check
      </button>
    </details>
  );
}
