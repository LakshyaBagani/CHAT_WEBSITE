import { useClient } from '@chat/core/react';
import { useState } from 'react';
import { Dialog, Picker, useTry, useUi } from './ui.tsx';

export function NewGroup({ onClose, first = [] }: { onClose(): void; first?: string[] }) {
  const client = useClient(), ui = useUi(), [attempt, busy] = useTry();
  const [members, setMembers] = useState<string[]>(first), [step, setStep] = useState(1), [name, setName] = useState(''), [about, setAbout] = useState('');
  return (
    <Dialog title={step === 1 ? 'New group' : 'Name the group'} onClose={onClose}>
      {step === 1 ? (
        <>
          <Picker chosen={members} onChange={setMembers} />
          <footer><span className="soft grow">{members.length ? `${members.length} chosen` : 'Choose people'}</span><button className="btn" disabled={!members.length} onClick={() => setStep(2)}>Next</button></footer>
        </>
      ) : (
        <form onSubmit={(e) => { e.preventDefault(); void attempt(async () => { const key = await client.createGroup(name.trim(), about.trim(), members); onClose(); ui.open(key); }); }}>
          <div className="pad fields">
            <label>Group name<input value={name} maxLength={100} autoFocus onChange={(e) => setName(e.target.value)} /></label>
            <label>Description (optional)<textarea value={about} maxLength={512} rows={3} onChange={(e) => setAbout(e.target.value)} /></label>
          </div>
          <footer><button type="button" className="btn flat" onClick={() => setStep(1)}>Back</button><button className="btn" disabled={!name.trim() || busy}>{busy ? 'Creating…' : 'Create group'}</button></footer>
        </form>
      )}
    </Dialog>
  );
}
