import { useEffect, useMemo, useState, type InputHTMLAttributes } from "react";
import { Link } from "./navigation";
import {
  ArrowLeft,
  Check,
  ChevronRight,
  Clipboard,
  Copy,
  Download,
  Landmark,
  Minus,
  PencilLine,
  Plus,
  ReceiptText,
  Share2,
  Trash2,
  Undo2,
  UsersRound,
  WalletCards,
} from "lucide-react";
import { Button } from "./ui";
import {
  amountToCents,
  calculateDivision,
  centsToInput,
  cloneDivision,
  createDivision,
  equalShares,
  formatARS,
  newId,
  nowIso,
  resultText,
  STORAGE_KEY,
  type Expense,
  type Participant,
  type Split,
  type SplitMode,
} from "./model";

const loadDivisions = (): Split[] => {
  try {
    const saved = localStorage.getItem(STORAGE_KEY);
    const parsed = saved ? JSON.parse(saved) : [];
    return Array.isArray(parsed) ? parsed : [];
  } catch {
    return [];
  }
};

const participantName = (division: Split, participantId: string) =>
  division.participants.find((participant) => participant.id === participantId)?.name ?? "Persona eliminada";

const newExpense = (participants: Participant[]): Expense => ({
  id: newId(),
  description: "Nuevo gasto",
  amountCents: 0,
  paidBy: [],
  participantIds: participants.map((participant) => participant.id),
  splitMode: "equal",
  exactShares: {},
});

const EmptyState = ({ onCreate }: { onCreate: () => void }) => (
  <section className="qs-card flex flex-col items-start gap-3 p-6">
    <h2 className="text-lg font-semibold">Todavía no hay divisiones</h2>
    <p className="qs-muted max-w-md text-sm">Agregá las personas y los gastos, indicá quién pagó y te decimos qué transferencias hacer.</p>
    <Button onClick={onCreate}><Plus className="h-4 w-4" /> Nueva división</Button>
  </section>
);

export default function Splitter() {
  const [divisions, setDivisions] = useState<Split[]>(loadDivisions);
  const [activeId, setActiveId] = useState<string | null>(null);
  const [newParticipantName, setNewParticipantName] = useState("");
  const [storageError, setStorageError] = useState(false);

  useEffect(() => {
    try {
      localStorage.setItem(STORAGE_KEY, JSON.stringify(divisions));
      setStorageError(false);
    } catch {
      setStorageError(true);
    }
  }, [divisions]);

  const activeDivision = divisions.find((division) => division.id === activeId) ?? null;
  const calculation = useMemo(
    () => (activeDivision ? calculateDivision(activeDivision) : null),
    [activeDivision],
  );

  const replaceDivision = (nextDivision: Split) => {
    setDivisions((current) => current.map((division) => (division.id === nextDivision.id ? nextDivision : division)));
  };

  const updateActive = (updater: (division: Split) => Split, resetsPayments = true) => {
    if (!activeDivision) return;
    if (resetsPayments && activeDivision.payments.length > 0) {
      const confirmed = window.confirm(
        "Este cambio recalculará las transferencias y reiniciará los pagos marcados. ¿Querés continuar?",
      );
      if (!confirmed) return;
    }
    const updated = updater(activeDivision);
    replaceDivision({
      ...updated,
      payments: resetsPayments ? [] : updated.payments,
      updatedAt: nowIso(),
    });
  };

  const createNewDivision = () => {
    const division = createDivision();
    setDivisions((current) => [division, ...current]);
    setActiveId(division.id);
  };

  const removeDivision = (division: Split) => {
    if (!window.confirm(`¿Borrar “${division.name}”? Esta acción no se puede deshacer.`)) return;
    setDivisions((current) => current.filter((item) => item.id !== division.id));
    if (activeId === division.id) setActiveId(null);
  };

  const duplicateDivision = (division: Split) => {
    const copy = cloneDivision(division);
    setDivisions((current) => [copy, ...current]);
    setActiveId(copy.id);
  };

  const exportDivision = (division: Split) => {
    const blob = new Blob([JSON.stringify(division, null, 2)], { type: "application/json" });
    const url = URL.createObjectURL(blob);
    const anchor = document.createElement("a");
    anchor.href = url;
    anchor.download = `${division.name.trim().toLowerCase().replace(/[^a-z0-9]+/g, "-") || "division"}.json`;
    anchor.click();
    URL.revokeObjectURL(url);
  };

  const addParticipant = () => {
    const name = newParticipantName.trim();
    if (!name || !activeDivision) return;
    updateActive((division) => ({
      ...division,
      participants: [...division.participants, { id: newId(), name }],
    }));
    setNewParticipantName("");
  };

  const deleteParticipant = (participantId: string) => {
    if (!activeDivision) return;
    const participant = participantName(activeDivision, participantId);
    if (!window.confirm(`¿Quitar a ${participant}? También se eliminarán sus asignaciones en los gastos.`)) return;
    updateActive((division) => ({
      ...division,
      participants: division.participants.filter((item) => item.id !== participantId),
      expenses: division.expenses.map((expense) => ({
        ...expense,
        participantIds: expense.participantIds.filter((id) => id !== participantId),
        paidBy: expense.paidBy.filter((payer) => payer.participantId !== participantId),
        exactShares: Object.fromEntries(
          Object.entries(expense.exactShares).filter(([id]) => id !== participantId),
        ),
      })),
    }));
  };

  const updateExpense = (expenseId: string, updater: (expense: Expense) => Expense) => {
    updateActive((division) => ({
      ...division,
      expenses: division.expenses.map((expense) => (expense.id === expenseId ? updater(expense) : expense)),
    }));
  };

  const shareSummary = async () => {
    if (!activeDivision || !calculation || calculation.issues.length > 0) return;
    const text = resultText(activeDivision, calculation);
    try {
      if (navigator.share) {
        await navigator.share({ title: activeDivision.name, text });
      } else {
        await navigator.clipboard.writeText(text);
        window.alert("Resumen copiado al portapapeles.");
      }
    } catch (error) {
      if ((error as DOMException).name !== "AbortError") window.alert("No se pudo compartir el resumen.");
    }
  };

  if (!activeDivision) {
    return (
      <div className="min-h-screen ">
        <div className="mx-auto max-w-6xl px-4 py-7 sm:px-6 lg:px-8">
          {storageError && <p role="alert" className="mb-4 rounded-xl bg-amber-100 p-4 text-sm text-amber-900">No pudimos guardar en este navegador. Exportá tus divisiones antes de cerrar esta pestaña.</p>}
          <div className="mb-8 flex flex-col gap-4 sm:flex-row sm:items-end sm:justify-between">
            <div>
                            <h1 className="text-2xl font-semibold">Dividir una cuenta</h1>
              <p className="qs-muted mt-1 text-sm">Sin registro. Se guarda en este navegador.</p>
            </div>
            {divisions.length > 0 && (
              <Button onClick={createNewDivision} className="h-11 rounded-lg  px-5 font-bold ">
                <Plus className="h-4 w-4" /> Nueva división
              </Button>
            )}
          </div>

          {divisions.length === 0 ? (
            <EmptyState onCreate={createNewDivision} />
          ) : (
            <section className="grid gap-4 md:grid-cols-2 xl:grid-cols-3">
              {divisions.map((division) => {
                const divisionCalculation = calculateDivision(division);
                const total = division.expenses.reduce((sum, expense) => sum + expense.amountCents, 0);
                return (
                  <article key={division.id} className="group rounded-xl border border-[var(--line)] bg-white p-6 shadow-sm transition hover:-translate-y-0.5 hover:shadow-lg hover:shadow-slate-900/5">
                    <div className="mb-8 flex items-start justify-between gap-4">
                      <div className="min-w-0">
                        <p className="truncate text-2xl font-bold tracking-tight">{division.name}</p>
                        <p className="mt-1 text-sm text-slate-500">
                          {division.participants.length} {division.participants.length === 1 ? "persona" : "personas"} · {division.expenses.length} {division.expenses.length === 1 ? "gasto" : "gastos"}
                        </p>
                      </div>
                      <span className="rounded-lg bg-[var(--sunken)] px-2.5 py-1 text-xs font-bold text-[var(--accent)]">ARS</span>
                    </div>
                    <p className="text-3xl tracking-tight">{formatARS(total)}</p>
                    <p className="mt-1 text-sm text-slate-500">
                      {divisionCalculation.issues.length > 0
                        ? "Faltan datos por completar"
                        : divisionCalculation.settlements.length === 0
                          ? "Todo está saldado"
                          : `${divisionCalculation.settlements.length} transferencia${divisionCalculation.settlements.length === 1 ? "" : "s"} pendiente${divisionCalculation.settlements.length === 1 ? "" : "s"}`}
                    </p>
                    <div className="mt-7 flex items-center gap-2">
                      <Button onClick={() => setActiveId(division.id)} className="h-10 flex-1 rounded-lg  font-bold ">
                        Abrir <ChevronRight className="h-4 w-4" />
                      </Button>
                      <Button aria-label={`Duplicar ${division.name}`} onClick={() => duplicateDivision(division)} size="icon" variant="outline" className="rounded-lg border-[var(--line)]">
                        <Copy className="h-4 w-4" />
                      </Button>
                      <Button aria-label={`Borrar ${division.name}`} onClick={() => removeDivision(division)} size="icon" variant="ghost" className="rounded-lg text-slate-500 hover:bg-red-50 hover:text-red-600">
                        <Trash2 className="h-4 w-4" />
                      </Button>
                    </div>
                  </article>
                );
              })}
            </section>
          )}
        </div>
      </div>
    );
  }

  const hasPayments = activeDivision.payments.length > 0;
  const totalExpenses = activeDivision.expenses.reduce((sum, expense) => sum + expense.amountCents, 0);

  return (
    <div className="min-h-screen ">
      <div className="mx-auto max-w-7xl px-4 py-6 sm:px-6 lg:px-8">
        {storageError && <p role="alert" className="mb-4 rounded-xl bg-amber-100 p-4 text-sm text-amber-900">No pudimos guardar en este navegador. Exportá esta división antes de cerrar la pestaña.</p>}
        <header className="qs-card mb-5 flex flex-wrap items-center gap-3 p-3">
          <Button onClick={() => setActiveId(null)} variant="ghost">
            <ArrowLeft className="h-4 w-4" /> Mis divisiones
          </Button>
          
          <div className="flex min-w-0 flex-1 items-center gap-2">
            <PencilLine className="h-4 w-4 qs-muted shrink-0" />
            <input
              aria-label="Nombre de la división"
              value={activeDivision.name}
              onChange={(event) => updateActive((division) => ({ ...division, name: event.target.value }), false)}
              onBlur={() => { if (!activeDivision.name.trim()) updateActive((division) => ({ ...division, name: "Nueva división" }), false); }}
              className="w-full min-w-0 bg-transparent text-xl font-semibold outline-none"
            />
          </div>
          <div className="ml-auto flex flex-wrap items-center gap-2">
            <Button onClick={() => exportDivision(activeDivision)} variant="outline">
              <Download className="h-4 w-4" /><span className="hidden sm:inline">Exportar</span>
            </Button>
            <Button onClick={shareSummary} disabled={!calculation || calculation.issues.length > 0} >
              <Share2 className="h-4 w-4" /><span className="hidden sm:inline">Compartir</span>
            </Button>
          </div>
        </header>

        <div className="mb-7 grid gap-3 sm:grid-cols-3">
          <div className="rounded-2xl border border-[var(--line)] bg-white px-4 py-3">
            <p className="text-xs font-bold text-slate-500">Total cargado</p>
            <p className="mt-1 text-2xl">{formatARS(totalExpenses)}</p>
          </div>
          <div className="rounded-2xl border border-[var(--line)] bg-white px-4 py-3">
            <p className="text-xs font-bold text-slate-500">Personas</p>
            <p className="mt-1 text-2xl">{activeDivision.participants.length}</p>
          </div>
          <div className="rounded-2xl border border-[var(--line)] bg-white px-4 py-3">
            <p className="text-xs font-bold text-slate-500">Estado</p>
            <p className="mt-1 text-2xl">{hasPayments ? `${activeDivision.payments.length} pago${activeDivision.payments.length === 1 ? "" : "s"}` : "Al día"}</p>
          </div>
        </div>

        <div className="grid items-start gap-6 xl:grid-cols-[minmax(0,1fr)_380px]">
          <div className="space-y-6">
            <section className="rounded-xl border border-[var(--line)] bg-white p-5 shadow-sm sm:p-7">
              <div className="mb-5 flex items-center justify-between gap-4">
                <div>
                  <p className="text-xs font-bold text-[var(--accent)]">Paso 1</p>
                  <h2 className="mt-1 text-2xl tracking-tight">¿Quiénes están?</h2>
                </div>
                <UsersRound className="h-6 w-6 text-[var(--accent)]" />
              </div>
              <div className="flex flex-wrap gap-2">
                {activeDivision.participants.map((participant) => (
                  <div key={participant.id} className="inline-flex items-center gap-2 rounded-lg bg-[var(--sunken)] py-1.5 pl-3 pr-1.5 text-sm font-semibold text-[var(--accent)]">
                    {participant.name}
                    <button onClick={() => deleteParticipant(participant.id)} aria-label={`Quitar a ${participant.name}`} className="rounded-lg p-1 text-[var(--accent)] transition hover:bg-white hover:text-red-600">
                      <Minus className="h-3.5 w-3.5" />
                    </button>
                  </div>
                ))}
              </div>
              <div className="mt-4 flex gap-2">
                <input
                  aria-label="Nombre de una persona"
                  maxLength={80}
                  value={newParticipantName}
                  onChange={(event) => setNewParticipantName(event.target.value)}
                  onKeyDown={(event) => { if (event.key === "Enter") addParticipant(); }}
                  placeholder="Nombre de una persona"
                  className="h-10 min-w-0 flex-1 rounded-xl border border-[var(--line)] bg-[var(--line)] px-3 text-sm outline-none transition focus:border-[var(--accent)] focus:ring-2 focus:ring-[var(--accent)]/15"
                />
                <Button aria-label="Agregar persona" onClick={addParticipant} variant="outline" className="h-10 rounded-xl border-[var(--line)] bg-white font-bold hover:bg-[var(--sunken)]">
                  <Plus className="h-4 w-4" /><span className="hidden sm:inline">Agregar</span>
                </Button>
              </div>
            </section>

            <section className="rounded-xl border border-[var(--line)] bg-white p-5 shadow-sm sm:p-7">
              <div className="mb-6 flex flex-wrap items-end justify-between gap-4">
                <div>
                  <p className="text-xs font-bold text-[var(--accent)]">Paso 2</p>
                  <h2 className="mt-1 text-2xl tracking-tight">Cargá los gastos</h2>
                </div>
                <Button
                  onClick={() => {
                    if (activeDivision.participants.length === 0) {
                      window.alert("Primero agregá al menos una persona.");
                      return;
                    }
                    updateActive((division) => ({ ...division, expenses: [...division.expenses, newExpense(division.participants)] }));
                  }}
                  className="rounded-lg  font-bold "
                >
                  <Plus className="h-4 w-4" /> Agregar gasto
                </Button>
              </div>

              {activeDivision.expenses.length === 0 ? (
                <div className="rounded-2xl border border-dashed border-[var(--line)] bg-[var(--sunken)] px-5 py-8 text-center">
                  <ReceiptText className="mx-auto h-7 w-7 text-[var(--accent)]" />
                  <p className="mt-3 font-semibold">Todavía no hay gastos.</p>
                  <p className="mt-1 text-sm text-slate-500">Podés cargar cena, compras, alojamiento o cualquier adelanto.</p>
                </div>
              ) : (
                <div className="space-y-5">
                  {activeDivision.expenses.map((expense, expenseIndex) => (
                    <ExpenseEditor
                      key={expense.id}
                      division={activeDivision}
                      expense={expense}
                      index={expenseIndex}
                      onChange={(updater) => updateExpense(expense.id, updater)}
                      onRemove={() => updateActive((division) => ({ ...division, expenses: division.expenses.filter((item) => item.id !== expense.id) }))}
                    />
                  ))}
                </div>
              )}
            </section>
          </div>

          <aside className="xl:sticky xl:top-6">
            <BalancePanel
              division={activeDivision}
              calculation={calculation!}
              onMarkPaid={(settlement) => updateActive((division) => ({
                ...division,
                payments: [...division.payments, {
                  id: newId(),
                  debtorParticipantId: settlement.debtorParticipantId,
                  creditorParticipantId: settlement.creditorParticipantId,
                  amountCents: settlement.amountCents,
                  paidAt: nowIso(),
                }],
              }), false)}
              onUndoPayment={(paymentId) => updateActive((division) => ({
                ...division,
                payments: division.payments.filter((payment) => payment.id !== paymentId),
              }), false)}
            />
          </aside>
        </div>
      </div>
    </div>
  );
}

function AmountInput({ amountCents, onAmountChange, ...props }: Omit<InputHTMLAttributes<HTMLInputElement>, 'value' | 'onChange' | 'type' | 'onFocus' | 'onBlur'> & {
  amountCents: number;
  onAmountChange: (amountCents: number) => void;
}) {
  const [editing, setEditing] = useState(false);
  const [draft, setDraft] = useState(() => centsToInput(amountCents));
  useEffect(() => { if (!editing) setDraft(centsToInput(amountCents)); }, [amountCents, editing]);
  return <input {...props} type="text" inputMode="decimal" value={draft}
    onFocus={() => setEditing(true)}
    onChange={event => { setDraft(event.target.value); onAmountChange(amountToCents(event.target.value)); }}
    onBlur={() => { setEditing(false); setDraft(centsToInput(amountCents)); }} />;
}

function ExpenseEditor({
  division,
  expense,
  index,
  onChange,
  onRemove,
}: {
  division: Split;
  expense: Expense;
  index: number;
  onChange: (updater: (expense: Expense) => Expense) => void;
  onRemove: () => void;
}) {
  const paidTotal = expense.paidBy.reduce((sum, payer) => sum + payer.amountCents, 0);
  const selectedParticipants = division.participants.filter((participant) => expense.participantIds.includes(participant.id));
  const setMode = (mode: SplitMode) => onChange((current) => ({
    ...current,
    splitMode: mode,
    exactShares: mode === "exact" ? equalShares(current.amountCents, current.participantIds) : current.exactShares,
  }));

  return (
    <article className="rounded-2xl border border-[var(--line)] bg-[var(--line)] p-4 sm:p-5">
      <div className="flex items-start gap-3">
        <span className="mt-1 flex h-7 w-7 shrink-0 items-center justify-center rounded-lg bg-[#17212b] text-xs font-bold text-white">{index + 1}</span>
        <div className="grid min-w-0 flex-1 gap-3 sm:grid-cols-[minmax(0,1fr)_150px]">
          <label className="text-xs font-bold text-slate-500">
            Qué fue
            <input
              value={expense.description}
              onChange={(event) => onChange((current) => ({ ...current, description: event.target.value }))}
              className="mt-1.5 h-10 w-full rounded-xl border border-[var(--line)] bg-white px-3 text-sm font-medium normal-case tracking-normal text-slate-900 outline-none focus:border-[var(--accent)] focus:ring-2 focus:ring-[var(--accent)]/15"
            />
          </label>
          <label className="text-xs font-bold text-slate-500">
            Total ARS
            <AmountInput
              min="0"
              step="0.01"
              inputMode="decimal"
              amountCents={expense.amountCents}
              onAmountChange={amountCents => onChange((current) => ({ ...current, amountCents }))}
              placeholder="0,00"
              className="mt-1.5 h-10 w-full rounded-xl border border-[var(--line)] bg-white px-3 text-sm font-medium normal-case tracking-normal text-slate-900 outline-none focus:border-[var(--accent)] focus:ring-2 focus:ring-[var(--accent)]/15"
            />
          </label>
        </div>
        <button onClick={onRemove} aria-label={`Eliminar ${expense.description}`} className="rounded-lg p-2 text-slate-400 transition hover:bg-red-50 hover:text-red-600">
          <Trash2 className="h-4 w-4" />
        </button>
      </div>

      <div className="mt-5 grid gap-5 border-t border-[var(--line)] pt-5 lg:grid-cols-2">
        <div>
          <p className="text-xs font-bold text-slate-500">Quién pagó</p>
          <div className="mt-2 space-y-2">
            {expense.paidBy.map((payer) => (
              <div key={payer.participantId} className="flex gap-2">
                <select
                  aria-label="Persona que pagó"
                  value={payer.participantId}
                  onChange={(event) => onChange((current) => ({
                    ...current,
                    paidBy: current.paidBy.map((item) => item.participantId === payer.participantId
                      ? { ...item, participantId: event.target.value }
                      : item),
                  }))}
                  className="h-9 min-w-0 flex-1 rounded-lg border border-[var(--line)] bg-white px-2 text-sm outline-none focus:border-[var(--accent)]"
                >
                  {division.participants.filter((participant) => participant.id === payer.participantId || !expense.paidBy.some((entry) => entry.participantId === participant.id)).map((participant) => <option key={participant.id} value={participant.id}>{participant.name}</option>)}
                </select>
                <AmountInput
                  min="0"
                  step="0.01"
                  inputMode="decimal"
                  aria-label={`Aporte de ${participantName(division, payer.participantId)}`}
                  amountCents={payer.amountCents}
                  onAmountChange={amountCents => onChange((current) => ({
                    ...current,
                    paidBy: current.paidBy.map((item) => item.participantId === payer.participantId
                      ? { ...item, amountCents }
                      : item),
                  }))}
                  placeholder="0,00"
                  className="h-9 w-28 rounded-lg border border-[var(--line)] bg-white px-2 text-right text-sm outline-none focus:border-[var(--accent)]"
                />
                <button onClick={() => onChange((current) => ({ ...current, paidBy: current.paidBy.filter((item) => item.participantId !== payer.participantId) }))} aria-label="Quitar pagador" className="rounded-lg px-1.5 text-slate-400 hover:bg-red-50 hover:text-red-600">
                  <Minus className="h-4 w-4" />
                </button>
              </div>
            ))}
          </div>
          {expense.paidBy.length < division.participants.length && (
            <button
              onClick={() => onChange((current) => {
                const available = division.participants.find((participant) => !current.paidBy.some((payer) => payer.participantId === participant.id));
                return available ? { ...current, paidBy: [...current.paidBy, { participantId: available.id, amountCents: 0 }] } : current;
              })}
              className="mt-2 inline-flex items-center gap-1 text-sm font-bold text-[var(--accent)] hover:text-[var(--accent)]"
            >
              <Plus className="h-3.5 w-3.5" /> Sumar pagador
            </button>
          )}
          <p className={`mt-2 text-xs font-medium ${paidTotal === expense.amountCents && expense.amountCents > 0 ? "text-[var(--accent)]" : "text-[#c75a22]"}`}>
            Aportes: {formatARS(paidTotal)} / {formatARS(expense.amountCents)}
          </p>
        </div>

        <div>
          <div className="flex flex-wrap items-center justify-between gap-2">
            <p className="text-xs font-bold text-slate-500">Quiénes participan</p>
            <div className="inline-flex rounded-lg bg-[var(--line)] p-0.5 text-xs font-bold">
              <button aria-pressed={expense.splitMode === "equal"} onClick={() => setMode("equal")} className={`rounded-md px-2 py-1 ${expense.splitMode === "equal" ? "bg-white text-slate-900 shadow-sm" : "text-slate-500"}`}>Igual</button>
              <button aria-pressed={expense.splitMode === "exact"} onClick={() => setMode("exact")} className={`rounded-md px-2 py-1 ${expense.splitMode === "exact" ? "bg-white text-slate-900 shadow-sm" : "text-slate-500"}`}>Exacto</button>
            </div>
          </div>
          <div className="mt-2 flex flex-wrap gap-1.5">
            {division.participants.map((participant) => {
              const selected = expense.participantIds.includes(participant.id);
              return (
                <button
                  key={participant.id}
                  aria-pressed={selected}
                  onClick={() => onChange((current) => ({
                    ...current,
                    participantIds: selected
                      ? current.participantIds.filter((id) => id !== participant.id)
                      : [...current.participantIds, participant.id],
                  }))}
                  className={`rounded-lg px-2.5 py-1 text-xs font-bold transition ${selected ? "bg-[#17212b] text-white" : "bg-[var(--line)] text-slate-500 hover:bg-[var(--line)]"}`}
                >
                  {selected && <Check className="mr-1 inline h-3 w-3" />}{participant.name}
                </button>
              );
            })}
          </div>
          {expense.splitMode === "equal" ? (
            <p className="mt-3 text-sm text-slate-500">
              {selectedParticipants.length > 0 ? `Cada persona: ${formatARS(Math.floor(expense.amountCents / selectedParticipants.length))} aprox.` : "Elegí a quiénes les corresponde."}
            </p>
          ) : (
            <div className="mt-3 space-y-1.5">
              {selectedParticipants.map((participant) => (
                <label key={participant.id} className="flex items-center gap-2 text-sm text-slate-600">
                  <span className="flex-1 truncate">{participant.name}</span>
                  <AmountInput
                    min="0"
                    step="0.01"
                    inputMode="decimal"
                    aria-label={`Importe asignado a ${participant.name}`}
                    amountCents={expense.exactShares[participant.id] ?? 0}
                    onAmountChange={amountCents => onChange((current) => ({
                      ...current,
                      exactShares: { ...current.exactShares, [participant.id]: amountCents },
                    }))}
                    placeholder="0,00"
                    className="h-8 w-28 rounded-lg border border-[var(--line)] bg-white px-2 text-right text-sm outline-none focus:border-[var(--accent)]"
                  />
                </label>
              ))}
            </div>
          )}
        </div>
      </div>
    </article>
  );
}

function BalancePanel({
  division,
  calculation,
  onMarkPaid,
  onUndoPayment,
}: {
  division: Split;
  calculation: ReturnType<typeof calculateDivision>;
  onMarkPaid: (settlement: ReturnType<typeof calculateDivision>["settlements"][number]) => void;
  onUndoPayment: (paymentId: string) => void;
}) {
  return (
    <section className="qs-card overflow-hidden">
      <div className="border-b border-slate-200 px-5 py-5 sm:px-6">
        <div className="flex items-start justify-between gap-3">
          <div>
            <p className="text-xs font-bold qs-accent">Paso 3</p>
            <h2 className="mt-1 text-2xl tracking-tight">El balance</h2>
          </div>
          <Landmark className="h-6 w-6 qs-accent" />
        </div>
      </div>

      {calculation.issues.length > 0 ? (
        <div className="px-5 py-6 sm:px-6">
          <p className="text-sm font-semibold qs-accent">Faltan algunos datos antes de calcular.</p>
          <ul className="mt-4 space-y-2 text-sm leading-relaxed text-slate-600">
            {calculation.issues.map((issue) => <li key={issue} className="flex gap-2"><span className="qs-accent">•</span>{issue}</li>)}
          </ul>
        </div>
      ) : (
        <div className="px-5 py-6 sm:px-6">
          <p className="text-sm text-slate-500">La menor cantidad de transferencias para quedar a mano.</p>
          <div className="mt-5 space-y-3">
            {calculation.settlements.length === 0 ? (
              <div className="rounded-2xl qs-sunken px-4 py-5 text-center">
                <Check className="mx-auto h-6 w-6 qs-accent" />
                <p className="mt-2 text-xl">Todo saldado</p>
                <p className="mt-1 text-sm text-slate-600">No quedan transferencias pendientes.</p>
              </div>
            ) : calculation.settlements.map((settlement) => (
              <div key={`${settlement.debtorParticipantId}-${settlement.creditorParticipantId}-${settlement.amountCents}`} className="rounded-2xl qs-sunken p-4">
                <div className="flex gap-2 text-sm leading-snug">
                  <span className="font-semibold">{participantName(division, settlement.debtorParticipantId)}</span>
                  <span className="text-slate-400">le paga</span>
                  <span className="font-bold qs-accent">{formatARS(settlement.amountCents)}</span>
                  <span className="text-slate-400">a</span>
                  <span className="font-semibold">{participantName(division, settlement.creditorParticipantId)}</span>
                </div>
                <Button onClick={() => onMarkPaid(settlement)} className="mt-3 h-9 w-full rounded-xl text-xs">
                  <Check className="h-3.5 w-3.5" /> Marcar como pagado
                </Button>
              </div>
            ))}
          </div>

          {division.payments.length > 0 && (
            <div className="mt-7 border-t border-slate-200 pt-5">
              <p className="text-xs font-bold text-slate-400">Pagos registrados</p>
              <div className="mt-3 space-y-2">
                {division.payments.map((payment) => (
                  <div key={payment.id} className="flex items-center gap-2 rounded-xl border border-slate-200 px-3 py-2.5 text-xs text-slate-600">
                    <Check className="h-4 w-4 shrink-0 qs-accent" />
                    <span className="min-w-0 flex-1 truncate">{participantName(division, payment.debtorParticipantId)} → {participantName(division, payment.creditorParticipantId)} · {formatARS(payment.amountCents)}</span>
                    <button onClick={() => onUndoPayment(payment.id)} className="rounded-lg p-1 text-slate-400 " aria-label="Deshacer pago">
                      <Undo2 className="h-3.5 w-3.5" />
                    </button>
                  </div>
                ))}
              </div>
            </div>
          )}

          <div className="mt-7 border-t border-slate-200 pt-5">
            <p className="text-xs font-bold text-slate-400">Saldos individuales</p>
            <div className="mt-3 space-y-2">
              {division.participants.map((participant) => {
                const balance = calculation.balances[participant.id] ?? 0;
                return (
                  <div key={participant.id} className="flex items-center justify-between text-sm">
                    <span className="text-slate-600">{participant.name}</span>
                    <span className={balance > 0 ? "font-bold qs-accent" : balance < 0 ? "font-bold qs-accent" : "font-bold text-slate-400"}>
                      {balance > 0 ? "+" : ""}{formatARS(balance)}
                    </span>
                  </div>
                );
              })}
            </div>
          </div>
        </div>
      )}
      <div className="flex items-center gap-2 qs-sunken px-5 py-3 text-xs text-slate-400 sm:px-6">
        <Clipboard className="h-3.5 w-3.5" /> Se guarda automáticamente en este navegador.
      </div>
    </section>
  );
}
