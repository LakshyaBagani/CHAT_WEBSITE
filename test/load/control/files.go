package control

// More files of a run that looks for limits.
const (
	WorkloadFile = "workload.json" // what people say and do, a talk.Profile
	RepairsFile  = "repairs.jsonl" // what was repaired, lines of repair.Event
	JournalFile  = "journal.jsonl" // everything that another controller needs to go on
	PricesFile   = "prices.json"   // the prices and what was approved, a budget.Prices
)
