#include "access/heapam.h"
#include "access/reloptions.h"
#include "access/tableam.h"
#include "commands/explain.h"
#include "catalog/pg_type.h"
#include "executor/executor.h"
#include "executor/tuptable.h"
#include "executor/node/nodeExtensible.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "nodes/execnodes.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "nodes/nodes.h"
#include "nodes/plannodes.h"
#include "nodes/relation.h"
#include "optimizer/pathnode.h"
#include "optimizer/paths.h"
#include "optimizer/planner.h"
#include "optimizer/pruning.h"
#include "optimizer/restrictinfo.h"
#include "parser/parsetree.h"
#include "postgres.h"
#include "utils/guc.h"
#include "utils/builtins.h"
#include "utils/datum.h"
#include "utils/elog.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/typcache.h"
#include "predictor/include/timeflux_init.hpp"
#include "storage/timeflux_storage_api.h"
#include "mot/include/timeflux_mot_init.hpp"

PG_MODULE_MAGIC;

/* Log levels: keep lifecycle on NOTICE, route verbose diagnostics to DEBUG1. */
#define TF_LOG_INFO(...) elog(NOTICE, __VA_ARGS__)
#define TF_LOG_TRACE(...) elog(DEBUG1, __VA_ARGS__)

extern "C" Datum timeflux_verify(PG_FUNCTION_ARGS);
extern "C" Datum timeflux_mark_table(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(timeflux_verify);
PG_FUNCTION_INFO_V1(timeflux_mark_table);
static void timeflux_init_once(bool log_rechain);
static void timeflux_install_hooks(bool log_rechain);

//verify the extension is loaded
Datum timeflux_verify(PG_FUNCTION_ARGS)
{
	timeflux_init_once(true);
	PG_RETURN_TEXT_P(
		cstring_to_text("[TimeFlux] extension loaded"));
}

// store the time column and the range
typedef struct TimeFluxRangePriv{
	char* timecol;//the name of the time column
	int time_attno;
	Datum range_lower;
	Datum range_upper;
	bool has_range;
	/* Planner-derived bound metadata used by executor/runtime EXPLAIN. */
	bool has_lower;
	bool has_upper;
	bool lower_inclusive;
	bool upper_inclusive;
	Oid range_type_oid;
	Const* lower_const;
	Const* upper_const;
	bool has_partition_pruning;
	int selected_partitions;
	int selected_subpartitions;
}TimeFluxRangePriv;

//mark a table as a timeseries table
Datum timeflux_mark_table(PG_FUNCTION_ARGS)
{
	timeflux_install_hooks(true);
	Oid relid = PG_GETARG_OID(0);
	text* time_col = PG_GETARG_TEXT_PP(1);

	if (!OidIsValid(relid)) {
		ereport(ERROR,
			(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
			 errmsg("Invalid relation ID")));
	}

	char* time_col_cstr = text_to_cstring(time_col);

	char* relname = get_rel_name(relid);
	char* nspname = NULL;
	if (relname != NULL) {
		nspname = get_namespace_name(get_rel_namespace(relid));
	}
	if (relname == NULL || nspname == NULL) {
		ereport(ERROR,
			(errcode(ERRCODE_UNDEFINED_TABLE),
			 errmsg("Invalid relation ID")));
	}
	char* rel_quoted = quote_qualified_identifier(nspname, relname);
	const char* time_col_quoted = quote_literal_cstr(time_col_cstr);

	StringInfoData sql;
	initStringInfo(&sql);
	appendStringInfo(&sql,
			 "ALTER TABLE %s SET (time_column = %s);",
			 rel_quoted,
			 time_col_quoted);

	if (SPI_connect() != SPI_OK_CONNECT) {
		ereport(ERROR, (errmsg("SPI connect failed")));
	}
	int rc = SPI_exec(sql.data, false, 0);
	SPI_finish();

	if (rc != SPI_OK_UTILITY) {
		ereport(ERROR,
			(errcode(ERRCODE_INTERNAL_ERROR),
			 errmsg("Failed to mark table as timeseries")));
	}

	pfree(rel_quoted);
	pfree(nspname);
	pfree(relname);

	PG_RETURN_TEXT_P(
		cstring_to_text("[TimeFlux] table marked as timeseries"));
}

static set_rel_pathlist_hook_type g_prev_set_rel_pathlist_hook = NULL;
static planner_hook_type g_prev_planner_hook = NULL;
static planner_hook_type g_prev_session_planner_hook = NULL;
static bool g_timeflux_hooks_installed = false;
static bool g_timeflux_guc_defined = false;
static bool g_timeflux_initialized = false;

static bool timeflux_guc_exists(const char* name)
{
	/*
	 * Use GetConfigOption with missing_ok=true to probe whether the GUC
	 * has already been defined.  find_option() is deliberately avoided
	 * because it also matches placeholders — auto-created by failed GUC
	 * lookups — which are not real definitions.  Treating a placeholder
	 * as "exists" would permanently skip the DefineCustom* call.
	 */
	const char *val = GetConfigOption(name, true, false);
	return val != NULL;
}

typedef enum TimeFluxWindowMode {
	TF_WINDOW_MODE_WRAPPER = 0,
	TF_WINDOW_MODE_KERNEL_FASTPATH = 1
} TimeFluxWindowMode;

typedef enum TimeFluxRangeMode {
	TF_RANGE_MODE_PRUNING_ONLY = 0
} TimeFluxRangeMode;

static int g_timeflux_window_mode = TF_WINDOW_MODE_KERNEL_FASTPATH;
static int g_timeflux_range_mode = TF_RANGE_MODE_PRUNING_ONLY;

static const struct config_enum_entry g_timeflux_window_mode_options[] = {
	{"wrapper", TF_WINDOW_MODE_WRAPPER, false},
	{"kernel_fastpath", TF_WINDOW_MODE_KERNEL_FASTPATH, false},
	{NULL, 0, false}
};

static const struct config_enum_entry g_timeflux_range_mode_options[] = {
	{"pruning_only", TF_RANGE_MODE_PRUNING_ONLY, false},
	{NULL, 0, false}
};

static const char* const TIMEFLUX_RANGE_SCAN_NAME = "TimeFluxTimeRangeScan";
static const char* const TIMEFLUX_WINDOW_AGG_NAME = "TimeFluxTimeWindowAgg";
typedef struct TimeFluxWindowPriv TimeFluxWindowPriv;

typedef struct TimeFluxWindowPlanStats {
	int total_windows;
	int fastpath_windows;
} TimeFluxWindowPlanStats;

/* ExtensiblePlanState is the state of the extensible plan
 * PlanState is the state of the child plan
 * because the child node maybe not a extensible node, so use planstate to wrap it
*/
typedef struct TimeFluxExtensibleState {
	ExtensiblePlanState eps;
	PlanState* ps;
	bool runtime_vectorized;
} TimeFluxExtensibleState;

/*
 * get the time column of the table
 */
static inline char* timeflux_get_time_column(Relation rel)
{
	if (rel == NULL || rel->rd_options == NULL) {
		return NULL;
	}
	StdRdOptions* opts = (StdRdOptions*)rel->rd_options;
	char* timecol = StdRdOptionsGetStringData(opts, time_column, NULL);
	if (timecol != NULL && timecol[0] != '\0' &&
		pg_strcasecmp(timecol, "UNDEFINED") != 0) {
		return timecol;
	}
	return NULL;
}

/*
 * check if the table is a timeseries table
*/
static inline bool timeflux_is_timeseries(Relation rel)
{
	if (rel == NULL || rel->rd_options == NULL) {
		return false;
	}
	StdRdOptions* opts = (StdRdOptions*)rel->rd_options;
	char* orient = StdRdOptionsGetStringData(opts, orientation, NULL);
	if (orient != NULL && pg_strcasecmp(orient, "timeseries") == 0) {
		return true;
	}
	return timeflux_get_time_column(rel) != NULL;
}


static void timeflux_begin_wrapper(ExtensiblePlanState* node,
				   EState* estate,
				   int eflags);
static TupleTableSlot* timeflux_exec_wrapper(ExtensiblePlanState* node);
static void timeflux_end_wrapper(ExtensiblePlanState* node);
static void timeflux_rescan_wrapper(ExtensiblePlanState* node);

static Plan* timeflux_plan_range_scan(PlannerInfo* root,
				      RelOptInfo* rel,
				      ExtensiblePath* best_path,
				      List* tlist,
				      List* clauses,
				      List* extensibleplans);

static Node* timeflux_create_range_plan_state(struct ExtensiblePlan* eplan);
static void timeflux_explain_range(ExtensiblePlanState* node,
				   List* ancestors,
				   ExplainState* es);
static const char* timeflux_datum_to_cstring(Datum value, Oid value_type);
static List* timeflux_serialize_range_priv(const TimeFluxRangePriv* priv);
static void timeflux_deserialize_range_priv(List* payload, TimeFluxRangePriv* out);
static List* timeflux_serialize_window_priv(const TimeFluxWindowPriv* priv);
static void timeflux_deserialize_window_priv(List* payload, TimeFluxWindowPriv* out);
static int timeflux_resolve_time_attno(TupleDesc desc, const char* timecol);
static void timeflux_collect_window_plan_stats(Plan* plan, TimeFluxWindowPlanStats* stats);
static bool timeflux_is_window_fastpath_candidate(const WindowAgg* wagg);
static bool timeflux_use_kernel_window_mode(void);
static Plan* timeflux_rewrite_windowagg_plan(Plan* plan, int* converted, int* unsupported);

static const ExtensiblePathMethods g_timeflux_range_path_methods = {
	TIMEFLUX_RANGE_SCAN_NAME, timeflux_plan_range_scan};

static ExtensiblePlanMethods g_timeflux_range_plan_methods = {
	(char*)TIMEFLUX_RANGE_SCAN_NAME, timeflux_create_range_plan_state};

static const ExtensibleExecMethods g_timeflux_range_exec_methods = {
	TIMEFLUX_RANGE_SCAN_NAME,
	timeflux_begin_wrapper,
	timeflux_exec_wrapper,
	timeflux_end_wrapper,
	timeflux_rescan_wrapper,
	timeflux_explain_range};

typedef enum TimeFluxBoundKind{
	TF_BOUND_NONE = 0,
	TF_BOUND_LOWER,
	TF_BOUND_UPPER
}TimeFluxBoundKind;

/*
 * check if the attribute number matches the time column
*/
static bool timeflux_attno_matches_timecol(Oid rel_oid, AttrNumber attno, const char* timecol){
	if(!OidIsValid(rel_oid) || attno <= 0 || timecol == NULL || timecol[0] == '\0'){
		return false;
	}
	char* attname = get_attname(rel_oid, attno, true);
	if(attname == NULL){
		return false;
	}
	return pg_strcasecmp(attname, timecol) == 0;
}

/*
 * get the variable and constant from the OpExpr
*/
static bool timeflux_get_var_const_from_opexpr(OpExpr* op, Var** out_var, Const** out_const, bool* var_on_left){
	if(op == NULL || out_var == NULL || out_const == NULL || var_on_left == NULL){
		return false;
	}
	if(list_length(op->args)!=2){
		return false;
	}
	Node* lhs = (Node*)linitial(op->args);
	Node* rhs = (Node*)lsecond(op->args);
	if(IsA(lhs, Var) && IsA(rhs, Const)){
		*out_var = (Var*)lhs;
		*out_const = (Const*)rhs;
		*var_on_left = true;
		return true;
	}
	if(IsA(lhs, Const) && IsA(rhs, Var)){
		*out_var = (Var*)rhs;
		*out_const = (Const*)lhs;
		*var_on_left = false;
		return true;
	}
	return false;
}

/*
 * resolve the bound kind from the operator name
*/
static TimeFluxBoundKind timeflux_resolve_bound_kind(const char* opname, bool var_on_left, bool* inclusive){
	*inclusive = false;
	if(opname == NULL){
		return TF_BOUND_NONE;
	}
	if(strcmp(opname, ">") == 0){
		return var_on_left ? TF_BOUND_LOWER : TF_BOUND_UPPER;
	}
	if(strcmp(opname, ">=") == 0){
		*inclusive = true;
		return var_on_left ? TF_BOUND_LOWER : TF_BOUND_UPPER;
	}
	if(strcmp(opname, "<") == 0){
		return var_on_left ? TF_BOUND_UPPER : TF_BOUND_LOWER;
	}
	if(strcmp(opname, "<=") == 0){
		*inclusive = true;
		return var_on_left ? TF_BOUND_UPPER : TF_BOUND_LOWER;
	}
	return TF_BOUND_NONE;
}

static void timeflux_try_extract_range_from_clauses(
	List* clauses, Oid rel_oid, Index rel_rti, const char* timecol, TimeFluxRangePriv* priv)
{
	if (clauses == NIL || !OidIsValid(rel_oid) || rel_rti <= 0 || timecol == NULL || priv == NULL) {
		return;
	}

	ListCell* lc = NULL;
	foreach (lc, clauses) {
		Node* n = (Node*)lfirst(lc);
		if (n == NULL) {
			continue;
		}

		/* clauses may contain RestrictInfo in some planner stages */
		if (IsA(n, RestrictInfo)) {
			n = (Node*)((RestrictInfo*)n)->clause;
		}
		if (!IsA(n, OpExpr)) {
			continue;
		}

		OpExpr* op = (OpExpr*)n;
		Var* v = NULL;
		Const* c = NULL;
		bool var_on_left = false;

		if (!timeflux_get_var_const_from_opexpr(op, &v, &c, &var_on_left)) {
			continue;
		}
		if (v->varno != rel_rti) {
			continue;
		}
		if (!timeflux_attno_matches_timecol(rel_oid, v->varattno, timecol)) {
			continue;
		}
		if (c->constisnull) {
			continue;
		}

		const char* opname = get_opname(op->opno);
		bool inclusive = false;
		TimeFluxBoundKind kind = timeflux_resolve_bound_kind(opname, var_on_left, &inclusive);
		if (kind == TF_BOUND_NONE) {
			continue;
		}

		/* keep a single type domain for now */
		if (priv->range_type_oid == InvalidOid) {
			priv->range_type_oid = c->consttype;
		} else if (priv->range_type_oid != c->consttype) {
			continue;
		}

		if (kind == TF_BOUND_LOWER) {
			priv->range_lower = c->constvalue;
			priv->lower_const = (Const*)copyObject(c);
			priv->has_lower = true;
			priv->lower_inclusive = inclusive;
		} else {
			priv->range_upper = c->constvalue;
			priv->upper_const = (Const*)copyObject(c);
			priv->has_upper = true;
			priv->upper_inclusive = inclusive;
		}
	}

	priv->has_range = (priv->has_lower || priv->has_upper);
}

/* Convert planner clause list into plain Expr list (strip RestrictInfo wrappers). */
static List* timeflux_normalize_plan_quals(List* clauses)
{
	if (clauses == NIL) {
		return NIL;
	}
	List* quals = NIL;
	ListCell* lc = NULL;
	foreach (lc, clauses) {
		Node* n = (Node*)lfirst(lc);
		if (n == NULL) {
			continue;
		}
		if (IsA(n, RestrictInfo)) {
			quals = lappend(quals, ((RestrictInfo*)n)->clause);
		} else {
			quals = lappend(quals, n);
		}
	}
	return quals;
}

/*
 * Transform the ExtensiblePath chosen by the optimizer to a ExtensiblePlan consumable by the executor
*/
static Plan* timeflux_plan_range_scan(PlannerInfo* root,
				      RelOptInfo* rel,
				      ExtensiblePath* best_path,
				      List* tlist,
				      List* clauses,
				      List* extensibleplans)
{
	/* Build a stable private payload: time column metadata + normalized bounds. */
	ExtensiblePlan* eplan = makeNode(ExtensiblePlan);
	Plan* first_child_plan = (extensibleplans != NIL) ? (Plan*)linitial(extensibleplans) : NULL;
	eplan->scan.plan.targetlist = tlist;
	/*
	 * Keep wrapper plan qual empty and delegate filtering to child plan.
	 * This avoids planner walkers touching non-standard wrapper qual content.
	 */
	eplan->scan.plan.qual = NIL;
	eplan->scan.plan.lefttree = NULL;
	eplan->scan.plan.righttree = NULL;
	eplan->scan.scanrelid = rel->relid; /* RT index */
	/*
	 * Keep planner/executor routing metadata aligned with child scan plan.
	 * Missing exec_nodes with EXEC_ON_DATANODES can crash upper nodes (e.g. Agg).
	 */
	if (first_child_plan != NULL) {
		eplan->scan.plan.exec_type = first_child_plan->exec_type;
		eplan->scan.plan.distributed_keys = first_child_plan->distributed_keys;
		eplan->scan.plan.exec_nodes = first_child_plan->exec_nodes;
		eplan->scan.plan.multiple = first_child_plan->multiple;
		eplan->scan.plan.dop = first_child_plan->dop;
		eplan->scan.plan.startup_cost = first_child_plan->startup_cost;
		eplan->scan.plan.total_cost = first_child_plan->total_cost;
		eplan->scan.plan.plan_rows = first_child_plan->plan_rows;
		eplan->scan.plan.plan_width = first_child_plan->plan_width;
	}

	eplan->flags = best_path->flags;
	/* Normalize child plan quals to plain Expr nodes (no RestrictInfo wrappers). */
	if (extensibleplans != NIL) {
		ListCell* lc = NULL;
		foreach (lc, extensibleplans) {
			Plan* child_plan = (Plan*)lfirst(lc);
			if (child_plan != NULL) {
				child_plan->qual = timeflux_normalize_plan_quals(child_plan->qual);
			}
		}
	}
	eplan->extensible_plans = extensibleplans;
	eplan->extensible_exprs = NIL;

	TimeFluxRangePriv* priv = (TimeFluxRangePriv*)palloc0(sizeof(TimeFluxRangePriv));
	/* initialize defaults */
	priv->timecol = NULL;
	priv->time_attno = InvalidAttrNumber;
	priv->range_lower = (Datum)0;
	priv->range_upper = (Datum)0;
	priv->has_range = false;
	priv->has_lower = false;
	priv->has_upper = false;
	priv->lower_inclusive = false;
	priv->upper_inclusive = false;
	priv->range_type_oid = InvalidOid;
	priv->lower_const = NULL;
	priv->upper_const = NULL;
	priv->has_partition_pruning = false;
	priv->selected_partitions = 0;
	priv->selected_subpartitions = 0;

	if(best_path->extensible_private != NIL){
		/* first element stores time column as TEXT Const node */
		Const* c = (Const*)linitial(best_path->extensible_private);
		if (c != NULL && IsA(c, Const) && !c->constisnull && c->consttype == TEXTOID) {
			priv->timecol = text_to_cstring(DatumGetTextP(c->constvalue));
		}
		if (list_length(best_path->extensible_private) >= 4) {
			Const* c_pruned = (Const*)list_nth(best_path->extensible_private, 1);
			Const* c_parts = (Const*)list_nth(best_path->extensible_private, 2);
			Const* c_subparts = (Const*)list_nth(best_path->extensible_private, 3);
			priv->has_partition_pruning =
				(c_pruned != NULL && IsA(c_pruned, Const) && !c_pruned->constisnull &&
				 DatumGetBool(c_pruned->constvalue));
			priv->selected_partitions =
				(c_parts != NULL && IsA(c_parts, Const) && !c_parts->constisnull) ?
				DatumGetInt32(c_parts->constvalue) : 0;
			priv->selected_subpartitions =
				(c_subparts != NULL && IsA(c_subparts, Const) && !c_subparts->constisnull) ?
				DatumGetInt32(c_subparts->constvalue) : 0;
		}
	}
	/* resolve base relation OID from rtable index */
	Oid rel_oid = InvalidOid;
	if (root != NULL && rel != NULL && rel->relid > 0 && root->simple_rte_array != NULL) {
		RangeTblEntry* rte = root->simple_rte_array[rel->relid];
		if (rte != NULL && rte->rtekind == RTE_RELATION) {
			rel_oid = rte->relid;
		}
	}
	if (OidIsValid(rel_oid) && priv->timecol != NULL) {
		int attno = get_attnum(rel_oid, priv->timecol);
		priv->time_attno = (attno > 0) ? attno : InvalidAttrNumber;
	}

	timeflux_try_extract_range_from_clauses(
		clauses, rel_oid, rel->relid, priv->timecol, priv);

	eplan->extensible_private = timeflux_serialize_range_priv(priv);
	eplan->extensible_plan_tlist = NIL;
    
	ExtensiblePlanMethods* methods =
		GetExtensiblePlanMethods(TIMEFLUX_RANGE_SCAN_NAME, true);
	eplan->methods =
		(methods != NULL) ? methods : &g_timeflux_range_plan_methods;
	TF_LOG_TRACE(
		"[timeflux][plan_range] child=%p exec_type=%d exec_nodes=%p",
		(void*)first_child_plan,
		(int)eplan->scan.plan.exec_type,
		(void*)eplan->scan.plan.exec_nodes);

	return (Plan*)eplan;
}


/* 
 * the state of the range scan 
 * TimeFluxRangePriv is the private data of the range scan but it is not for runtime
  * so use TimeFluxRangeState to use for runtime
*/
typedef struct TimeFluxRangeState{
	TimeFluxExtensibleState tes;
	bool is_vec;
	bool has_range;
	bool has_lower;
	bool has_upper;
	bool lower_inclusive;
	bool upper_inclusive;
	Oid range_type_oid;
	int time_attno;
	Datum range_lower;
	Datum range_upper;
	bool has_partition_pruning;
	int selected_partitions;
	int selected_subpartitions;
	bool debug_logged;
	uint64 debug_rows_seen;
}TimeFluxRangeState;


/*
 * create the plan state of the range scan
*/
static Node* timeflux_create_range_plan_state(struct ExtensiblePlan* eplan)
{
	TimeFluxRangeState* state = (TimeFluxRangeState*)palloc0(
		sizeof(TimeFluxRangeState));
	NodeSetTag(state, T_ExtensiblePlanState);
	state->tes.eps.methods = &g_timeflux_range_exec_methods;
	state->tes.eps.extensible_ps = NIL;
	state->tes.ps = NULL;
	
	state->is_vec = false;
	state->has_range = false;
	state->has_lower = false;
	state->has_upper = false;
	state->lower_inclusive = false;
	state->upper_inclusive = false;
	state->range_type_oid = InvalidOid;
	state->time_attno = InvalidAttrNumber;
	state->range_lower = 0;
	state->range_upper = 0;
	state->has_partition_pruning = false;
	state->selected_partitions = 0;
	state->selected_subpartitions = 0;
	state->debug_logged = false;
	state->debug_rows_seen = 0;
	return (Node*)state;
}

/*
 * explain the range scan
*/
static void timeflux_explain_range(ExtensiblePlanState* node,
	List* ancestors,
	ExplainState* es)
{
	/* EXPLAIN should print range details with type-aware Datum formatting. */
	ExtensiblePlan* eplan = (ExtensiblePlan*)node->ss.ps.plan;
	TimeFluxRangePriv priv_buf;
	TimeFluxRangePriv* priv = &priv_buf;
	timeflux_deserialize_range_priv(eplan->extensible_private, priv);

	ExplainPropertyText("TimeFlux", "TimeRangeScan", es);
	if (priv->timecol) {
		ExplainPropertyText("time_column", priv->timecol, es);
	}
	if (priv->has_range) {
		if (priv->has_lower) {
			ExplainPropertyText("range_lower", timeflux_datum_to_cstring(priv->range_lower, priv->range_type_oid), es);
			ExplainPropertyText("lower_inclusive", priv->lower_inclusive ? "true" : "false", es);
		}
		if (priv->has_upper) {
			ExplainPropertyText("range_upper", timeflux_datum_to_cstring(priv->range_upper, priv->range_type_oid), es);
			ExplainPropertyText("upper_inclusive", priv->upper_inclusive ? "true" : "false", es);
		}
		ExplainPropertyInteger("range_type_oid", (int)priv->range_type_oid, es);
    }
	ExplainPropertyText("partition_pruning", priv->has_partition_pruning ? "true" : "false", es);
	ExplainPropertyInteger("selected_partitions", priv->selected_partitions, es);
	ExplainPropertyInteger("selected_subpartitions", priv->selected_subpartitions, es);
}

/*
 * 
*/
static void timeflux_set_rel_pathlist(PlannerInfo* root,
				      RelOptInfo* rel,
				      Index rti,
				      RangeTblEntry* rte)
{
	/*
	 * Inject a TimeFlux path for timeseries relations and bias its cost by
	 * pruning effectiveness when partition pruning metadata is available.
	 */
	if (g_prev_set_rel_pathlist_hook) {
		g_prev_set_rel_pathlist_hook(root, rel, rti, rte);
	}
	if (rte == NULL || rte->rtekind != RTE_RELATION ||
	    !OidIsValid(rte->relid)) {
		TF_LOG_TRACE("[timeflux][pathlist] skip: invalid RTE or relid");
		return;
	}
	Relation heaprel = heap_open(rte->relid, NoLock);
	bool enabled = timeflux_is_timeseries(heaprel);
	char* timecol = timeflux_get_time_column(heaprel);
	bool has_partition_pruning = false;
	int selected_parts = 0;
	int selected_subparts = 0;
	TimeFluxRangePriv range_probe;
	memset(&range_probe, 0, sizeof(range_probe));
	range_probe.time_attno = InvalidAttrNumber;
	range_probe.range_type_oid = InvalidOid;
	if (enabled && timecol != NULL && rel->baserestrictinfo != NIL) {
		timeflux_try_extract_range_from_clauses(
			rel->baserestrictinfo, rte->relid, rti, timecol, &range_probe);
	}
	if (enabled && timecol != NULL && rte->ispartrel && rel->baserestrictinfo != NIL &&
		range_probe.has_range) {
		PruningResult* pruning_result =
			partitionPruningForRestrictInfo(root, rte, heaprel, rel->baserestrictinfo);
		if (pruning_result != NULL) {
			has_partition_pruning = true;
			rel->pruning_result = pruning_result;
			selected_parts = bms_num_members(pruning_result->bm_rangeSelectedPartitions) +
				bms_num_members(pruning_result->intervalSelectedPartitions);
			if (pruning_result->ls_selectedSubPartitions != NIL) {
				ListCell* lc = NULL;
				foreach (lc, pruning_result->ls_selectedSubPartitions) {
					SubPartitionPruningResult* sub_res = (SubPartitionPruningResult*)lfirst(lc);
					if (sub_res != NULL) {
						selected_subparts += bms_num_members(sub_res->bm_selectedSubPartitions);
					}
				}
			}
		}
	}
	heap_close(heaprel, NoLock);
	TF_LOG_TRACE(
		"[timeflux][pathlist] relid=%u enabled=%d timecol=%s ispartrel=%d restrictinfo=%d",
		rte->relid,
		enabled ? 1 : 0,
		(timecol != NULL ? timecol : "<null>"),
		rte->ispartrel ? 1 : 0,
		(rel->baserestrictinfo != NIL) ? 1 : 0);

	if (!enabled || timecol == NULL) {
		TF_LOG_TRACE("[timeflux][pathlist] skip: not timeseries or time_column unset");
		return;
	}
	if (!has_partition_pruning) {
		TF_LOG_TRACE("[timeflux][pathlist] skip: no partition pruning metadata");
		return;
	}

	Path* subpath = NULL;
	if (rel->cheapest_total_path != NIL) {
		/* cheapest_total_path is a List* in this openGauss branch. */
		ListCell* lc = NULL;
		foreach (lc, rel->cheapest_total_path) {
			Path* candidate = (Path*)lfirst(lc);
			if (candidate != NULL) {
				subpath = candidate;
				break;
			}
		}
	}
	if (subpath == NULL && rel->pathlist != NIL) {
		subpath = (Path*)linitial(rel->pathlist);
	}
	if (subpath == NULL) {
		TF_LOG_TRACE("[timeflux][pathlist] skip: no subpath found");
		return;
	}
	TF_LOG_TRACE(
		"[timeflux][pathlist] subpath=%p locator_type=%d exec_type=%d dist_bms=%p",
		(void*)subpath,
		(int)subpath->locator_type,
		(int)subpath->exec_type,
		(void*)subpath->distribution.bms_data_nodeids);

	ExtensiblePath* expath =
		(ExtensiblePath*)palloc0(sizeof(ExtensiblePath));
	expath->path.type = T_ExtensiblePath;
	expath->path.pathtype = T_ExtensiblePlan;
	expath->path.parent = rel;
	expath->path.pathtarget = subpath->pathtarget;
	expath->path.param_info = NULL;
	expath->path.rows = subpath->rows;
	expath->path.multiple = subpath->multiple;
	double cost_factor = 0.99;
	if (has_partition_pruning && selected_parts > 0) {
		cost_factor = 0.92; /* stronger preference when predicates prune partitions */
	}
	expath->path.startup_cost = subpath->startup_cost * cost_factor;
	expath->path.total_cost = subpath->total_cost * cost_factor;
	expath->path.stream_cost = subpath->stream_cost;
	expath->path.pathkeys = subpath->pathkeys;
	expath->path.distribute_keys = subpath->distribute_keys;
	expath->path.locator_type = subpath->locator_type;
	expath->path.exec_type = subpath->exec_type;
	expath->path.rangelistOid = subpath->rangelistOid;
	expath->path.dop = subpath->dop;
	expath->path.distribution = subpath->distribution;
	expath->flags = 0;
	expath->extensible_paths = list_make1(subpath);
	text* tc = cstring_to_text(timecol);
	expath->extensible_private = list_make4(
		makeConst(TEXTOID, -1, InvalidOid, -1, PointerGetDatum(tc), false, false),
		makeConst(BOOLOID, -1, InvalidOid, sizeof(bool),
			BoolGetDatum(has_partition_pruning), false, true),
		makeConst(INT4OID, -1, InvalidOid, sizeof(int32),
			Int32GetDatum(selected_parts), false, true),
		makeConst(INT4OID, -1, InvalidOid, sizeof(int32),
			Int32GetDatum(selected_subparts), false, true));
	expath->methods = &g_timeflux_range_path_methods;

	add_path(root, rel, &expath->path);
	set_cheapest(rel, root);
	TF_LOG_TRACE(
		"[timeflux][pathlist] injected path: relid=%u method=%s cost_factor=%.2f",
		rte->relid,
		expath->methods->ExtensibleName,
		cost_factor);
}

/*
 * TimeWindowAgg: planner wrapper (keeps core WindowAgg for correctness)
 */

static Node* timeflux_create_window_plan_state(struct ExtensiblePlan* eplan);
static void timeflux_explain_window(ExtensiblePlanState* node,
				    List* ancestors,
				    ExplainState* es);

static ExtensiblePlanMethods g_timeflux_window_plan_methods = {
	(char*)TIMEFLUX_WINDOW_AGG_NAME, timeflux_create_window_plan_state};

static const ExtensibleExecMethods g_timeflux_window_exec_methods = {
	TIMEFLUX_WINDOW_AGG_NAME,
	timeflux_begin_wrapper,
	timeflux_exec_wrapper,
	timeflux_end_wrapper,
	timeflux_rescan_wrapper,
	timeflux_explain_window};


typedef struct TimeFluxWindowPriv{
	bool vectorized;
	bool runtime_vectorized;
	bool timeflux_fastpath;
	int frame_options;
	int64 start_offset;
	bool start_unbounded;
	int part_num;
	int part_col_idx[8];
}TimeFluxWindowPriv;

typedef enum TimeFluxWindowAggKind {
	TF_WIN_AGG_SUM = 1,
	TF_WIN_AGG_COUNT = 2,
	TF_WIN_AGG_AVG = 3,
	TF_WIN_AGG_MIN = 4,
	TF_WIN_AGG_MAX = 5
} TimeFluxWindowAggKind;

typedef struct TimeFluxWindowFuncSpec {
	int resno;
	int arg_attno;
	Oid arg_type;
	Oid result_type;
	TimeFluxWindowAggKind kind;
} TimeFluxWindowFuncSpec;

typedef struct TimeFluxWindowBufferedRow {
	Datum* values;
	bool* isnull;
	Datum* out_values;
	bool* out_isnull;
} TimeFluxWindowBufferedRow;

typedef struct TimeFluxWindowState {
	TimeFluxExtensibleState tes;
	TimeFluxWindowPriv priv;
	List* func_specs;
	TimeFluxWindowBufferedRow* rows;
	int row_count;
	int row_capacity;
	int next_row;
	bool materialized;
	TupleDesc child_desc;
	TupleDesc output_desc;
} TimeFluxWindowState;

/*
 * ExtensiblePlan private payload must be a Node tree.
 * Serialize custom range private data into a List of Node values.
 */
static List* timeflux_serialize_range_priv(const TimeFluxRangePriv* priv)
{
	List* payload = NIL;
	text* tc = cstring_to_text((priv != NULL && priv->timecol != NULL) ? priv->timecol : "");
	payload = lappend(payload, makeConst(TEXTOID, -1, InvalidOid, -1, PointerGetDatum(tc), false, false));
	payload = lappend(payload, makeConst(BOOLOID, -1, InvalidOid, sizeof(bool),
		BoolGetDatum((priv != NULL && priv->has_range)), false, true));
	payload = lappend(payload, makeConst(BOOLOID, -1, InvalidOid, sizeof(bool),
		BoolGetDatum((priv != NULL && priv->has_lower)), false, true));
	payload = lappend(payload, makeConst(BOOLOID, -1, InvalidOid, sizeof(bool),
		BoolGetDatum((priv != NULL && priv->has_upper)), false, true));
	payload = lappend(payload, makeConst(BOOLOID, -1, InvalidOid, sizeof(bool),
		BoolGetDatum((priv != NULL && priv->lower_inclusive)), false, true));
	payload = lappend(payload, makeConst(BOOLOID, -1, InvalidOid, sizeof(bool),
		BoolGetDatum((priv != NULL && priv->upper_inclusive)), false, true));
	payload = lappend(payload, makeConst(INT4OID, -1, InvalidOid, sizeof(int32),
		Int32GetDatum((priv != NULL) ? (int32)priv->range_type_oid : (int32)InvalidOid), false, true));
	payload = lappend(payload, makeConst(INT4OID, -1, InvalidOid, sizeof(int32),
		Int32GetDatum((priv != NULL) ? (int32)priv->time_attno : (int32)InvalidAttrNumber), false, true));
	payload = lappend(payload,
		(priv != NULL && priv->lower_const != NULL) ?
			copyObject(priv->lower_const) : (Node*)makeNullConst(INT4OID, -1, InvalidOid));
	payload = lappend(payload,
		(priv != NULL && priv->upper_const != NULL) ?
			copyObject(priv->upper_const) : (Node*)makeNullConst(INT4OID, -1, InvalidOid));
	payload = lappend(payload, makeConst(BOOLOID, -1, InvalidOid, sizeof(bool),
		BoolGetDatum((priv != NULL && priv->has_partition_pruning)), false, true));
	payload = lappend(payload, makeConst(INT4OID, -1, InvalidOid, sizeof(int32),
		Int32GetDatum((priv != NULL) ? priv->selected_partitions : 0), false, true));
	payload = lappend(payload, makeConst(INT4OID, -1, InvalidOid, sizeof(int32),
		Int32GetDatum((priv != NULL) ? priv->selected_subpartitions : 0), false, true));
	return payload;
}

static void timeflux_deserialize_range_priv(List* payload, TimeFluxRangePriv* out)
{
	if (out == NULL) {
		return;
	}
	memset_s(out, sizeof(TimeFluxRangePriv), 0, sizeof(TimeFluxRangePriv));
	if (payload == NIL || list_length(payload) < 7) {
		return;
	}
	Const* c_timecol = (Const*)list_nth(payload, 0);
	Const* c_has_range = (Const*)list_nth(payload, 1);
	Const* c_has_lower = (Const*)list_nth(payload, 2);
	Const* c_has_upper = (Const*)list_nth(payload, 3);
	Const* c_lower_inc = (Const*)list_nth(payload, 4);
	Const* c_upper_inc = (Const*)list_nth(payload, 5);
	Const* c_type_oid = (Const*)list_nth(payload, 6);
	Const* c_time_attno = (list_length(payload) >= 8) ? (Const*)list_nth(payload, 7) : NULL;
	if (c_timecol != NULL && IsA(c_timecol, Const) && !c_timecol->constisnull && c_timecol->consttype == TEXTOID) {
		char* tc = text_to_cstring(DatumGetTextP(c_timecol->constvalue));
		out->timecol = (tc != NULL && tc[0] != '\0') ? pstrdup(tc) : NULL;
	}
	out->has_range = (c_has_range != NULL && IsA(c_has_range, Const) && !c_has_range->constisnull &&
		DatumGetBool(c_has_range->constvalue));
	out->has_lower = (c_has_lower != NULL && IsA(c_has_lower, Const) && !c_has_lower->constisnull &&
		DatumGetBool(c_has_lower->constvalue));
	out->has_upper = (c_has_upper != NULL && IsA(c_has_upper, Const) && !c_has_upper->constisnull &&
		DatumGetBool(c_has_upper->constvalue));
	out->lower_inclusive = (c_lower_inc != NULL && IsA(c_lower_inc, Const) && !c_lower_inc->constisnull &&
		DatumGetBool(c_lower_inc->constvalue));
	out->upper_inclusive = (c_upper_inc != NULL && IsA(c_upper_inc, Const) && !c_upper_inc->constisnull &&
		DatumGetBool(c_upper_inc->constvalue));
	out->range_type_oid = (Oid)((c_type_oid != NULL && IsA(c_type_oid, Const) && !c_type_oid->constisnull) ?
		DatumGetInt32(c_type_oid->constvalue) : (int32)InvalidOid);
	out->time_attno = (c_time_attno != NULL && IsA(c_time_attno, Const) && !c_time_attno->constisnull) ?
		(int)DatumGetInt32(c_time_attno->constvalue) : InvalidAttrNumber;

	if (list_length(payload) >= 9) {
		Node* lower = (Node*)list_nth(payload, 8);
		if (lower != NULL && IsA(lower, Const) && !((Const*)lower)->constisnull) {
			out->lower_const = (Const*)lower;
			out->range_lower = out->lower_const->constvalue;
			out->has_lower = true;
		}
	}
	if (list_length(payload) >= 10) {
		Node* upper = (Node*)list_nth(payload, 9);
		if (upper != NULL && IsA(upper, Const) && !((Const*)upper)->constisnull) {
			out->upper_const = (Const*)upper;
			out->range_upper = out->upper_const->constvalue;
			out->has_upper = true;
		}
	}
	if (!out->has_lower) {
		out->lower_const = NULL;
	}
	if (!out->has_upper) {
		out->upper_const = NULL;
	}
	out->has_range = (out->has_lower || out->has_upper);
	if (list_length(payload) >= 13) {
		Const* c_pruned = (Const*)list_nth(payload, 10);
		Const* c_parts = (Const*)list_nth(payload, 11);
		Const* c_subparts = (Const*)list_nth(payload, 12);
		out->has_partition_pruning =
			(c_pruned != NULL && IsA(c_pruned, Const) && !c_pruned->constisnull &&
			 DatumGetBool(c_pruned->constvalue));
		out->selected_partitions =
			(c_parts != NULL && IsA(c_parts, Const) && !c_parts->constisnull) ?
			DatumGetInt32(c_parts->constvalue) : 0;
		out->selected_subpartitions =
			(c_subparts != NULL && IsA(c_subparts, Const) && !c_subparts->constisnull) ?
			DatumGetInt32(c_subparts->constvalue) : 0;
	}
}

static List* timeflux_serialize_window_priv(const TimeFluxWindowPriv* priv)
{
	List* payload = NIL;
	payload = lappend(payload, makeConst(BOOLOID, -1, InvalidOid, sizeof(bool),
		BoolGetDatum((priv != NULL && priv->vectorized)), false, true));
	payload = lappend(payload, makeConst(BOOLOID, -1, InvalidOid, sizeof(bool),
		BoolGetDatum((priv != NULL && priv->runtime_vectorized)), false, true));
	payload = lappend(payload, makeConst(BOOLOID, -1, InvalidOid, sizeof(bool),
		BoolGetDatum((priv != NULL && priv->timeflux_fastpath)), false, true));
	payload = lappend(payload, makeConst(INT4OID, -1, InvalidOid, sizeof(int32),
		Int32GetDatum((priv != NULL) ? priv->frame_options : 0), false, true));
	payload = lappend(payload, makeConst(INT8OID, -1, InvalidOid, sizeof(int64),
		Int64GetDatum((priv != NULL) ? priv->start_offset : 0), false, true));
	payload = lappend(payload, makeConst(BOOLOID, -1, InvalidOid, sizeof(bool),
		BoolGetDatum((priv != NULL && priv->start_unbounded)), false, true));
	payload = lappend(payload, makeConst(INT4OID, -1, InvalidOid, sizeof(int32),
		Int32GetDatum((priv != NULL) ? priv->part_num : 0), false, true));
	for (int i = 0; i < 8; i++) {
		payload = lappend(payload, makeConst(INT4OID, -1, InvalidOid, sizeof(int32),
			Int32GetDatum((priv != NULL) ? priv->part_col_idx[i] : 0), false, true));
	}
	return payload;
}

static void timeflux_deserialize_window_priv(List* payload, TimeFluxWindowPriv* out)
{
	if (out == NULL) {
		return;
	}
	out->vectorized = false;
	out->runtime_vectorized = false;
	out->timeflux_fastpath = false;
	out->frame_options = 0;
	out->start_offset = 0;
	out->start_unbounded = false;
	out->part_num = 0;
	for (int i = 0; i < 8; i++) {
		out->part_col_idx[i] = 0;
	}
	if (payload == NIL || list_length(payload) < 2) {
		return;
	}
	Const* c_plan = (Const*)list_nth(payload, 0);
	Const* c_runtime = (Const*)list_nth(payload, 1);
	out->vectorized = (c_plan != NULL && IsA(c_plan, Const) && !c_plan->constisnull &&
		DatumGetBool(c_plan->constvalue));
	out->runtime_vectorized = (c_runtime != NULL && IsA(c_runtime, Const) && !c_runtime->constisnull &&
		DatumGetBool(c_runtime->constvalue));
	if (list_length(payload) >= 6) {
		Const* c_fast = (Const*)list_nth(payload, 2);
		Const* c_frame = (Const*)list_nth(payload, 3);
		Const* c_offset = (Const*)list_nth(payload, 4);
		Const* c_unbounded = (Const*)list_nth(payload, 5);
		out->timeflux_fastpath = (c_fast != NULL && IsA(c_fast, Const) && !c_fast->constisnull &&
			DatumGetBool(c_fast->constvalue));
		out->frame_options = (c_frame != NULL && IsA(c_frame, Const) && !c_frame->constisnull) ?
			DatumGetInt32(c_frame->constvalue) : 0;
		out->start_offset = (c_offset != NULL && IsA(c_offset, Const) && !c_offset->constisnull) ?
			DatumGetInt64(c_offset->constvalue) : 0;
		out->start_unbounded = (c_unbounded != NULL && IsA(c_unbounded, Const) && !c_unbounded->constisnull &&
			DatumGetBool(c_unbounded->constvalue));
	}
	if (list_length(payload) >= 15) {
		Const* c_part_num = (Const*)list_nth(payload, 6);
		out->part_num = (c_part_num != NULL && IsA(c_part_num, Const) && !c_part_num->constisnull) ?
			DatumGetInt32(c_part_num->constvalue) : 0;
		if (out->part_num > 8) {
			out->part_num = 8;
		}
		for (int i = 0; i < 8; i++) {
			Const* c_part_col = (Const*)list_nth(payload, 7 + i);
			out->part_col_idx[i] =
				(c_part_col != NULL && IsA(c_part_col, Const) && !c_part_col->constisnull) ?
				DatumGetInt32(c_part_col->constvalue) : 0;
		}
	}
}

/*
 * Convert a typed Datum to C string for EXPLAIN output.
 * Caller can pass InvalidOid to get "<unknown>" placeholder.
 */
static const char* timeflux_datum_to_cstring(Datum value, Oid value_type)
{
	if (!OidIsValid(value_type)) {
		return "<unknown>";
	}
	Oid typ_output = InvalidOid;
	bool typ_is_varlena = false;
	getTypeOutputInfo(value_type, &typ_output, &typ_is_varlena);
	return OidOutputFunctionCall(typ_output, value);
}

/*
 * Generic type-aware Datum compare helper based on type cache comparator.
 * Returns false when the type has no btree-like comparator support.
 */
static bool timeflux_compare_datum(Datum left, Datum right, Oid value_type, int32* cmp_result)
{
	if (cmp_result == NULL || !OidIsValid(value_type)) {
		return false;
	}
	TypeCacheEntry* typ_entry = lookup_type_cache(value_type, TYPECACHE_CMP_PROC_FINFO);
	if (typ_entry == NULL || !OidIsValid(typ_entry->cmp_proc)) {
		return false;
	}
	*cmp_result = DatumGetInt32(FunctionCall2Coll(
		&typ_entry->cmp_proc_finfo, InvalidOid, left, right));
	return true;
}

/*
 * Evaluate extracted range against one tuple value from the child slot.
 * Nulls are treated as non-matching to keep SQL predicate semantics.
 */
static bool timeflux_value_matches_range(Datum value, bool isnull, TimeFluxRangeState* rs)
{
	if (rs == NULL || !rs->has_range || !OidIsValid(rs->range_type_oid) || isnull) {
		return false;
	}
	int32 cmp = 0;
	if (rs->has_lower) {
		if (!timeflux_compare_datum(value, rs->range_lower, rs->range_type_oid, &cmp)) {
			return true; /* fallback: do not filter when compare is unsupported */
		}
		if (rs->lower_inclusive) {
			if (cmp < 0) {
				return false;
			}
		} else if (cmp <= 0) {
			return false;
		}
	}
	if (rs->has_upper) {
		if (!timeflux_compare_datum(value, rs->range_upper, rs->range_type_oid, &cmp)) {
			return true;
		}
		if (rs->upper_inclusive) {
			if (cmp > 0) {
				return false;
			}
		} else if (cmp >= 0) {
			return false;
		}
	}
	return true;
}

/*
 * Check whether this command type is currently supported by TimeFlux planner hook.
 */
static inline bool timeflux_support_command(CmdType command_type)
{
	return command_type == CMD_SELECT;
}

/*
 * Resolve time column attribute number from a runtime tuple descriptor.
 * Relation options may carry quoted/qualified names; normalize before matching.
 */
static int timeflux_resolve_time_attno(TupleDesc desc, const char* timecol)
{
	if (desc == NULL || timecol == NULL || timecol[0] == '\0') {
		return InvalidAttrNumber;
	}

	char* name = pstrdup(timecol);
	int len = (int)strlen(name);
	while (len > 0 && isspace((unsigned char)name[len - 1])) {
		name[--len] = '\0';
	}
	int start = 0;
	while (name[start] != '\0' && isspace((unsigned char)name[start])) {
		start++;
	}
	if (start > 0) {
		memmove_s(name, strlen(name) + 1, name + start, strlen(name + start) + 1);
		len = (int)strlen(name);
	}

	/* strip surrounding single/double quotes if present */
	if (len >= 2 &&
		((name[0] == '\'' && name[len - 1] == '\'') ||
		 (name[0] == '"' && name[len - 1] == '"'))) {
		name[len - 1] = '\0';
		memmove_s(name, len, name + 1, len - 1);
	}

	/* keep identifier suffix for forms like schema.tbl.col or tbl.col */
	char* dot = strrchr(name, '.');
	const char* lookup = (dot != NULL && dot[1] != '\0') ? (dot + 1) : name;

	for (int i = 0; i < desc->natts; i++) {
		if (namestrcmp(&desc->attrs[i].attname, lookup) == 0) {
			return i + 1;
		}
	}
	for (int i = 0; i < desc->natts; i++) {
		if (pg_strcasecmp(NameStr(desc->attrs[i].attname), lookup) == 0) {
			return i + 1;
		}
	}

	int attno = SPI_fnumber(desc, lookup);
	return (attno > 0) ? attno : InvalidAttrNumber;
}


static Node* timeflux_create_window_plan_state(struct ExtensiblePlan* eplan)
{
	TimeFluxWindowState* state = (TimeFluxWindowState*)palloc0(
		sizeof(TimeFluxWindowState));

	NodeSetTag(state, T_ExtensiblePlanState);
	state->tes.eps.methods = &g_timeflux_window_exec_methods;
	state->tes.eps.extensible_ps = NIL;
	state->tes.ps = NULL;
	state->func_specs = NIL;
	state->rows = NULL;
	state->row_count = 0;
	state->row_capacity = 0;
	state->next_row = 0;
	state->materialized = false;
	state->child_desc = NULL;
	state->output_desc = NULL;
	return (Node*)state;
}

static void timeflux_explain_window(ExtensiblePlanState* node,
	List* ancestors,
	ExplainState* es)
{
	/* Show planner intent and runtime execution mode separately. */
	ExtensiblePlan* eplan = (ExtensiblePlan*)node->ss.ps.plan;
	TimeFluxWindowPriv priv_buf;
	TimeFluxWindowPriv* priv = &priv_buf;
	timeflux_deserialize_window_priv(eplan->extensible_private, priv);

	ExplainPropertyText("TimeFlux", "TimeWindowAgg", es);
	ExplainPropertyLong("PlannerVectorized", priv->vectorized ? 1 : 0, es);
	ExplainPropertyLong("RuntimeVectorized", priv->runtime_vectorized ? 1 : 0, es);
	ExplainPropertyText("Fastpath", priv->timeflux_fastpath ? "timeflux" : "wrapper", es);
	ExplainPropertyLong("StartOffset", priv->start_offset, es);
}

static bool timeflux_query_has_timeseries_table(Query* parse)
{
	if (parse == NULL || parse->rtable == NIL) {
		TF_LOG_TRACE("[timeflux][planner] skip timeseries check: empty parse/rtable");
		return false;
	}
	ListCell* lc = NULL;
	foreach (lc, parse->rtable) {
		RangeTblEntry* rte = (RangeTblEntry*)lfirst(lc);
		if (rte && rte->rtekind == RTE_RELATION &&
		    OidIsValid(rte->relid)) {
			Relation heaprel = heap_open(rte->relid, NoLock);
			bool ok = timeflux_is_timeseries(heaprel);
			char* tc = timeflux_get_time_column(heaprel);
			TF_LOG_TRACE(
				"[timeflux][planner] rtable relid=%u timeseries=%d timecol=%s",
				rte->relid,
				ok ? 1 : 0,
				(tc != NULL ? tc : "<null>"));
			heap_close(heaprel, NoLock);
			if (ok) {
				return true;
			}
		}
	}
	return false;
}

/*
 * Fastpath whitelist for kernel window execution:
 * - ROWS frame only
 * - end bound is CURRENT ROW
 * - start bound is UNBOUNDED PRECEDING or OFFSET PRECEDING
 */
static bool timeflux_is_window_fastpath_candidate(const WindowAgg* wagg)
{
	if (wagg == NULL) {
		return false;
	}
	int frame = wagg->frameOptions;
	bool is_rows = (frame & FRAMEOPTION_ROWS) != 0;
	bool end_current_row = (frame & FRAMEOPTION_END_CURRENT_ROW) != 0;
	bool start_unbounded_preceding =
		(frame & FRAMEOPTION_START_UNBOUNDED_PRECEDING) != 0;
	bool start_offset_preceding =
		(frame & FRAMEOPTION_START_VALUE_PRECEDING) != 0;
	return is_rows && end_current_row &&
		(start_unbounded_preceding || start_offset_preceding);
}

static void timeflux_collect_window_plan_stats(Plan* plan, TimeFluxWindowPlanStats* stats)
{
	if (plan == NULL || stats == NULL) {
		return;
	}
	if (nodeTag(plan) == T_WindowAgg || nodeTag(plan) == T_VecWindowAgg) {
		WindowAgg* wagg = (WindowAgg*)plan;
		stats->total_windows++;
		if (timeflux_is_window_fastpath_candidate(wagg)) {
			stats->fastpath_windows++;
		}
	}
	timeflux_collect_window_plan_stats(plan->lefttree, stats);
	timeflux_collect_window_plan_stats(plan->righttree, stats);
}

static bool timeflux_use_kernel_window_mode(void)
{
	const char* mode = GetConfigOptionByName("timeflux.window_mode", NULL);
	return (mode != NULL && strcmp(mode, "kernel_fastpath") == 0);
}

/*
 * Build wrapper output targetlist as pure INDEX_VAR pass-through Vars.
 * This avoids evaluating WindowFunc expressions outside WindowAgg nodes.
 */
static List* timeflux_build_passthrough_tlist(List* child_tlist)
{
	List* tlist = NIL;
	int out_resno = 1;
	ListCell* lc = NULL;
	foreach (lc, child_tlist) {
		TargetEntry* tle = (TargetEntry*)lfirst(lc);
		if (tle == NULL || tle->resjunk) {
			continue;
		}
		Expr* expr = (Expr*)tle->expr;
		Var* v = makeVar(INDEX_VAR,
			out_resno,
			exprType((Node*)expr),
			exprTypmod((Node*)expr),
			exprCollation((Node*)expr),
			0);
		TargetEntry* out_tle = makeTargetEntry((Expr*)v,
			out_resno,
			(tle->resname != NULL) ? pstrdup(tle->resname) : NULL,
			false);
		tlist = lappend(tlist, out_tle);
		out_resno++;
	}
	return tlist;
}

static bool timeflux_const_to_int64(Node* node, int64* out)
{
	if (out == NULL || node == NULL || !IsA(node, Const)) {
		return false;
	}
	Const* c = (Const*)node;
	if (c->constisnull) {
		return false;
	}
	if (c->consttype == INT8OID) {
		*out = DatumGetInt64(c->constvalue);
		return true;
	}
	if (c->consttype == INT4OID) {
		*out = (int64)DatumGetInt32(c->constvalue);
		return true;
	}
	if (c->consttype == INT2OID) {
		*out = (int64)DatumGetInt16(c->constvalue);
		return true;
	}
	return false;
}

static bool timeflux_window_targetlist_supported(WindowAgg* wagg, int64* start_offset)
{
	if (wagg == NULL || wagg->plan.targetlist == NIL) {
		return false;
	}
	if ((wagg->frameOptions & FRAMEOPTION_START_VALUE_PRECEDING) != 0) {
		if (!timeflux_const_to_int64(wagg->startOffset, start_offset) || *start_offset < 0) {
			return false;
		}
	} else {
		*start_offset = 0;
	}
	ListCell* lc = NULL;
	foreach (lc, wagg->plan.targetlist) {
		TargetEntry* tle = (TargetEntry*)lfirst(lc);
		if (tle == NULL || tle->resjunk) {
			continue;
		}
		Node* expr = (Node*)tle->expr;
		if (expr == NULL) {
			return false;
		}
		if (IsA(expr, Var)) {
			Var* v = (Var*)expr;
			if (v->varattno <= 0) {
				return false;
			}
			continue;
		}
		if (!IsA(expr, WindowFunc)) {
			return false;
		}
		WindowFunc* wf = (WindowFunc*)expr;
		if (!wf->winagg || wf->winref != wagg->winref) {
			return false;
		}
		char* fname = get_func_name(wf->winfnoid);
		if (fname == NULL ||
			(pg_strcasecmp(fname, "sum") != 0 &&
			 pg_strcasecmp(fname, "count") != 0 &&
			 pg_strcasecmp(fname, "avg") != 0 &&
			 pg_strcasecmp(fname, "min") != 0 &&
			 pg_strcasecmp(fname, "max") != 0)) {
			return false;
		}
		if (pg_strcasecmp(fname, "sum") == 0 ||
			pg_strcasecmp(fname, "avg") == 0 ||
			pg_strcasecmp(fname, "min") == 0 ||
			pg_strcasecmp(fname, "max") == 0) {
			if (list_length(wf->args) != 1 || !IsA((Node*)linitial(wf->args), Var)) {
				return false;
			}
			Var* arg = (Var*)linitial(wf->args);
			if (arg->varattno <= 0 ||
				(arg->vartype != INT2OID && arg->vartype != INT4OID && arg->vartype != INT8OID)) {
				return false;
			}
			if (pg_strcasecmp(fname, "sum") == 0 && wf->wintype != INT8OID) {
				return false;
			}
			if (pg_strcasecmp(fname, "avg") == 0 &&
				wf->wintype != NUMERICOID && wf->wintype != FLOAT8OID) {
				return false;
			}
			if ((pg_strcasecmp(fname, "min") == 0 || pg_strcasecmp(fname, "max") == 0) &&
				wf->wintype != arg->vartype) {
				return false;
			}
		} else if (!wf->winstar) {
			if (list_length(wf->args) > 1) {
				return false;
			}
			if (list_length(wf->args) == 1 && !IsA((Node*)linitial(wf->args), Var)) {
				return false;
			}
		}
	}
	return true;
}

static Plan* timeflux_make_window_fastpath_plan(WindowAgg* wagg)
{
	ExtensiblePlan* eplan = makeNode(ExtensiblePlan);
	List* passthrough_tlist = timeflux_build_passthrough_tlist(wagg->plan.targetlist);

	eplan->scan.scanrelid = 0;
	eplan->scan.plan.targetlist = passthrough_tlist;
	eplan->scan.plan.qual = NIL;
	eplan->scan.plan.lefttree = NULL;
	eplan->scan.plan.righttree = NULL;
	eplan->flags = 0;
	eplan->extensible_plans = (wagg->plan.lefttree != NULL) ? list_make1(wagg->plan.lefttree) : NIL;
	eplan->extensible_exprs = NIL;
	eplan->extensible_plan_tlist = wagg->plan.targetlist;

	TimeFluxWindowPriv* priv = (TimeFluxWindowPriv*)palloc0(sizeof(TimeFluxWindowPriv));
	priv->vectorized = (nodeTag(wagg) == T_VecWindowAgg);
	priv->runtime_vectorized = false;
	priv->timeflux_fastpath = true;
	priv->frame_options = wagg->frameOptions;
	priv->start_unbounded = (wagg->frameOptions & FRAMEOPTION_START_UNBOUNDED_PRECEDING) != 0;
	priv->start_offset = 0;
	if ((wagg->frameOptions & FRAMEOPTION_START_VALUE_PRECEDING) != 0) {
		(void)timeflux_const_to_int64(wagg->startOffset, &priv->start_offset);
	}
	priv->part_num = (wagg->partNumCols > 8) ? 8 : wagg->partNumCols;
	for (int i = 0; i < priv->part_num; i++) {
		priv->part_col_idx[i] = wagg->partColIdx[i];
	}
	eplan->extensible_private = timeflux_serialize_window_priv(priv);

	eplan->scan.plan.startup_cost = wagg->plan.startup_cost;
	eplan->scan.plan.total_cost = wagg->plan.total_cost;
	eplan->scan.plan.plan_rows = wagg->plan.plan_rows;
	eplan->scan.plan.plan_width = wagg->plan.plan_width;
	eplan->scan.plan.exec_type = wagg->plan.exec_type;
	eplan->scan.plan.distributed_keys = wagg->plan.distributed_keys;
	eplan->scan.plan.exec_nodes = wagg->plan.exec_nodes;
	eplan->scan.plan.multiple = wagg->plan.multiple;
	eplan->scan.plan.dop = wagg->plan.dop;

	ExtensiblePlanMethods* methods = GetExtensiblePlanMethods(
		TIMEFLUX_WINDOW_AGG_NAME, true);
	eplan->methods = (methods != NULL)
				 ? methods
				 : &g_timeflux_window_plan_methods;
	return (Plan*)eplan;
}

static Plan* timeflux_rewrite_windowagg_plan(Plan* plan, int* converted, int* unsupported)
{
	if (plan == NULL) {
		return NULL;
	}

	plan->lefttree = timeflux_rewrite_windowagg_plan(plan->lefttree, converted, unsupported);
	plan->righttree = timeflux_rewrite_windowagg_plan(plan->righttree, converted, unsupported);

	if (nodeTag(plan) == T_WindowAgg || nodeTag(plan) == T_VecWindowAgg) {
		WindowAgg* wagg = (WindowAgg*)plan;
		int64 start_offset = 0;
		if (timeflux_is_window_fastpath_candidate(wagg) &&
			timeflux_window_targetlist_supported(wagg, &start_offset) &&
			wagg->plan.lefttree != NULL) {
			if (converted != NULL) {
				(*converted)++;
			}
			return timeflux_make_window_fastpath_plan(wagg);
		}
		if (unsupported != NULL) {
			(*unsupported)++;
		}
	}
	return plan;
}

static Plan* timeflux_wrap_windowagg_plan(Plan* plan)
{
	/* Wrap WindowAgg family nodes so TimeFlux can add runtime behavior safely. */
	if (plan == NULL) {
		return NULL;
	}

	plan->lefttree = timeflux_wrap_windowagg_plan(plan->lefttree);
	plan->righttree = timeflux_wrap_windowagg_plan(plan->righttree);

	if (nodeTag(plan) == T_WindowAgg || nodeTag(plan) == T_VecWindowAgg) {
		ExtensiblePlan* eplan = makeNode(ExtensiblePlan);
		List* passthrough_tlist = timeflux_build_passthrough_tlist(plan->targetlist);

		/* wrapper: execute original WindowAgg as our child */
		eplan->scan.scanrelid = 0;
		eplan->scan.plan.targetlist = passthrough_tlist;
		eplan->scan.plan.qual = NIL;
		eplan->scan.plan.lefttree = NULL;
		eplan->scan.plan.righttree = NULL;

		eplan->flags = 0;
		eplan->extensible_plans = list_make1(plan);
		eplan->extensible_exprs = NIL;
		eplan->extensible_private = NIL;

		TimeFluxWindowPriv* priv = (TimeFluxWindowPriv*)palloc0(sizeof(TimeFluxWindowPriv));
		priv->vectorized = (nodeTag(plan) == T_VecWindowAgg);
		priv->runtime_vectorized = false;
		eplan->extensible_private = timeflux_serialize_window_priv(priv);

		eplan->extensible_plan_tlist =
			plan->targetlist; /* required when scanrelid=0 */

		eplan->scan.plan.startup_cost = plan->startup_cost;
		eplan->scan.plan.total_cost = plan->total_cost;
		eplan->scan.plan.plan_rows = plan->plan_rows;
		eplan->scan.plan.plan_width = plan->plan_width;

		ExtensiblePlanMethods* methods = GetExtensiblePlanMethods(
			TIMEFLUX_WINDOW_AGG_NAME, true);
		eplan->methods = (methods != NULL)
					 ? methods
					 : &g_timeflux_window_plan_methods;

		return (Plan*)eplan;
	}

	return plan;
}

static PlannedStmt* timeflux_planner_hook(Query* parse,
					  int cursorOptions,
					  ParamListInfo boundParams)
{
	/* Current command matrix: SELECT only, with explicit early fallback. */
	PlannedStmt* stmt = NULL;
	if (g_prev_planner_hook != NULL && g_prev_planner_hook != timeflux_planner_hook) {
		stmt = g_prev_planner_hook(parse, cursorOptions, boundParams);
	} else if (g_prev_session_planner_hook != NULL &&
		   g_prev_session_planner_hook != timeflux_planner_hook &&
		   g_prev_session_planner_hook != g_prev_planner_hook) {
		stmt = g_prev_session_planner_hook(parse, cursorOptions, boundParams);
	} else {
		stmt = standard_planner(parse, cursorOptions, boundParams);
	}

	if (parse == NULL || !timeflux_support_command(parse->commandType)) {
		TF_LOG_TRACE("[timeflux][planner_hook] skip: unsupported command");
		return stmt;
	}
	if (!timeflux_query_has_timeseries_table(parse)) {
		TF_LOG_TRACE("[timeflux][planner_hook] skip: no timeseries table in query");
		return stmt;
	}

	if (timeflux_use_kernel_window_mode()) {
		TimeFluxWindowPlanStats stats = {0, 0};
		timeflux_collect_window_plan_stats(stmt->planTree, &stats);
		int unsupported = stats.total_windows - stats.fastpath_windows;
		if (stats.total_windows > 0) {
			TF_LOG_TRACE(
				"[timeflux][planner_hook] kernel_fastpath mode: rewrite supported windows "
				"(windows=%d fastpath_candidates=%d unsupported=%d)",
				stats.total_windows,
				stats.fastpath_windows,
				unsupported);
		}
		int converted = 0;
		int rewrite_unsupported = 0;
		stmt->planTree = timeflux_rewrite_windowagg_plan(stmt->planTree, &converted, &rewrite_unsupported);
		if (converted > 0 || rewrite_unsupported > 0) {
			TF_LOG_TRACE(
				"[timeflux][planner_hook] TimeFlux window fastpath converted=%d fallback=%d",
				converted,
				rewrite_unsupported);
		}
		if (rewrite_unsupported > 0) {
			TF_LOG_TRACE(
				"[timeflux][planner_hook] unsupported fastpath frames fallback to native kernel path "
				"(no specialized timeflux optimization)");
		}
		return stmt;
	}

	TF_LOG_TRACE("[timeflux][planner_hook] wrapping WindowAgg nodes");
	stmt->planTree = timeflux_wrap_windowagg_plan(stmt->planTree);
	return stmt;
}

static void timeflux_begin_wrapper(ExtensiblePlanState* node,
				   EState* estate,
				   int eflags)
{
	TimeFluxExtensibleState* st = (TimeFluxExtensibleState*)node;
	ExtensiblePlan* eplan = (ExtensiblePlan*)node->ss.ps.plan;

	List* child_states = NIL;
	PlanState* first_child = NULL;
	ListCell* lc = NULL;
	foreach (lc, eplan->extensible_plans) {
		Plan* child_plan = (Plan*)lfirst(lc);
		PlanState* child_state =
			ExecInitNode(child_plan, estate, eflags);
		child_states = lappend(child_states, child_state);
		if (first_child == NULL) {
			first_child = child_state;
		}
	}
	node->extensible_ps = child_states;
	st->ps = first_child;
	st->runtime_vectorized = (st->ps != NULL && st->ps->vectorized);
	node->ss.ps.vectorized = st->runtime_vectorized;

	/*
	 * Range scan state is initialized from planner private payload and child
	 * tuple descriptor once child node is available.
	 */
	if (strcmp(node->methods->ExtensibleName, TIMEFLUX_RANGE_SCAN_NAME) == 0) {
		TimeFluxRangeState* rs = (TimeFluxRangeState*)node;
		rs->is_vec = st->runtime_vectorized;
		rs->time_attno = InvalidAttrNumber;
		rs->debug_logged = false;
		rs->debug_rows_seen = 0;
		if (eplan->extensible_private != NIL) {
			TimeFluxRangePriv priv_buf;
			TimeFluxRangePriv* priv = &priv_buf;
			timeflux_deserialize_range_priv(eplan->extensible_private, priv);
			rs->has_range = priv->has_range;
			rs->has_lower = priv->has_lower;
			rs->has_upper = priv->has_upper;
			rs->lower_inclusive = priv->lower_inclusive;
			rs->upper_inclusive = priv->upper_inclusive;
			rs->range_type_oid = priv->range_type_oid;
			rs->time_attno = priv->time_attno;
			rs->range_lower = priv->range_lower;
			rs->range_upper = priv->range_upper;
			rs->has_partition_pruning = priv->has_partition_pruning;
			rs->selected_partitions = priv->selected_partitions;
			rs->selected_subpartitions = priv->selected_subpartitions;
			if (rs->time_attno <= 0 && st->ps != NULL && priv->timecol != NULL) {
				TupleDesc plan_desc = ExecGetResultType(st->ps);
				TupleDesc slot_desc = (st->ps->ps_ResultTupleSlot != NULL) ?
					st->ps->ps_ResultTupleSlot->tts_tupleDescriptor : NULL;
				if (plan_desc != NULL) {
					rs->time_attno = timeflux_resolve_time_attno(plan_desc, priv->timecol);
				}
				if (rs->time_attno <= 0 && slot_desc != NULL) {
					rs->time_attno = timeflux_resolve_time_attno(slot_desc, priv->timecol);
				}
				TF_LOG_TRACE(
					"[timeflux][exec_begin][range] desc_natts plan=%d slot=%d",
					(plan_desc != NULL) ? plan_desc->natts : -1,
					(slot_desc != NULL) ? slot_desc->natts : -1);
				if (slot_desc != NULL) {
					for (int i = 0; i < slot_desc->natts && i < 8; i++) {
						TF_LOG_TRACE(
							"[timeflux][exec_begin][range] slot_attr[%d]=%s type=%u",
							i + 1,
							NameStr(slot_desc->attrs[i].attname),
							slot_desc->attrs[i].atttypid);
					}
				}
			}
			TF_LOG_TRACE(
				"[timeflux][exec_begin][range] has_range=%d has_lower=%d has_upper=%d "
				"type_oid=%u timecol=%s time_attno=%d runtime_vec=%d",
				rs->has_range ? 1 : 0,
				rs->has_lower ? 1 : 0,
				rs->has_upper ? 1 : 0,
				rs->range_type_oid,
				(priv->timecol != NULL) ? priv->timecol : "<null>",
				rs->time_attno,
				rs->is_vec ? 1 : 0);
			TF_LOG_TRACE(
				"[timeflux][exec_begin][range] pruning=%d selected_parts=%d selected_subparts=%d",
				rs->has_partition_pruning ? 1 : 0,
				rs->selected_partitions,
				rs->selected_subpartitions);
		}
	}

	/* Window wrappers track actual runtime vectorization for EXPLAIN. */
	if (strcmp(node->methods->ExtensibleName, TIMEFLUX_WINDOW_AGG_NAME) == 0 &&
		eplan->extensible_private != NIL) {
		TimeFluxWindowState* ws = (TimeFluxWindowState*)node;
		TimeFluxWindowPriv priv_buf;
		timeflux_deserialize_window_priv(eplan->extensible_private, &priv_buf);
		priv_buf.runtime_vectorized = st->runtime_vectorized;
		ws->priv = priv_buf;
		ws->child_desc = (st->ps != NULL) ? ExecGetResultType(st->ps) : NULL;
		ws->output_desc = node->ss.ps.ps_ResultTupleSlot != NULL ?
			node->ss.ps.ps_ResultTupleSlot->tts_tupleDescriptor : NULL;
		eplan->extensible_private = timeflux_serialize_window_priv(&priv_buf);
	}
}

static Datum timeflux_copy_slot_datum(Datum value, bool isnull, Oid type_oid)
{
	if (isnull) {
		return (Datum)0;
	}
	int16 typ_len = 0;
	bool typ_by_val = false;
	get_typlenbyval(type_oid, &typ_len, &typ_by_val);
	return datumCopy(value, typ_by_val, typ_len);
}

static void timeflux_prepare_window_specs(TimeFluxWindowState* ws, List* tlist)
{
	if (ws == NULL || ws->func_specs != NIL || tlist == NIL) {
		return;
	}
	ListCell* lc = NULL;
	foreach (lc, tlist) {
		TargetEntry* tle = (TargetEntry*)lfirst(lc);
		if (tle == NULL || tle->resjunk || !IsA((Node*)tle->expr, WindowFunc)) {
			continue;
		}
		WindowFunc* wf = (WindowFunc*)tle->expr;
		char* fname = get_func_name(wf->winfnoid);
		TimeFluxWindowFuncSpec* spec =
			(TimeFluxWindowFuncSpec*)palloc0(sizeof(TimeFluxWindowFuncSpec));
		spec->resno = tle->resno;
		spec->result_type = wf->wintype;
		if (fname != NULL && pg_strcasecmp(fname, "sum") == 0) {
			Var* arg = (Var*)linitial(wf->args);
			spec->kind = TF_WIN_AGG_SUM;
			spec->arg_attno = arg->varattno;
			spec->arg_type = arg->vartype;
		} else if (fname != NULL && pg_strcasecmp(fname, "avg") == 0) {
			Var* arg = (Var*)linitial(wf->args);
			spec->kind = TF_WIN_AGG_AVG;
			spec->arg_attno = arg->varattno;
			spec->arg_type = arg->vartype;
		} else if (fname != NULL && pg_strcasecmp(fname, "min") == 0) {
			Var* arg = (Var*)linitial(wf->args);
			spec->kind = TF_WIN_AGG_MIN;
			spec->arg_attno = arg->varattno;
			spec->arg_type = arg->vartype;
		} else if (fname != NULL && pg_strcasecmp(fname, "max") == 0) {
			Var* arg = (Var*)linitial(wf->args);
			spec->kind = TF_WIN_AGG_MAX;
			spec->arg_attno = arg->varattno;
			spec->arg_type = arg->vartype;
		} else {
			spec->kind = TF_WIN_AGG_COUNT;
			spec->arg_attno = (wf->winstar || wf->args == NIL) ? 0 :
				((Var*)linitial(wf->args))->varattno;
			spec->arg_type = (spec->arg_attno > 0) ? ((Var*)linitial(wf->args))->vartype : InvalidOid;
		}
		ws->func_specs = lappend(ws->func_specs, spec);
	}
}

static bool timeflux_window_partition_changed(TimeFluxWindowState* ws, int left, int right)
{
	if (ws == NULL || ws->priv.part_num <= 0 || left < 0 || right < 0) {
		return false;
	}
	for (int i = 0; i < ws->priv.part_num; i++) {
		int attno = ws->priv.part_col_idx[i];
		if (attno <= 0 || ws->child_desc == NULL || attno > ws->child_desc->natts) {
			continue;
		}
		bool left_null = ws->rows[left].isnull[attno - 1];
		bool right_null = ws->rows[right].isnull[attno - 1];
		if (left_null != right_null) {
			return true;
		}
		if (left_null && right_null) {
			continue;
		}
		Oid typid = ws->child_desc->attrs[attno - 1].atttypid;
		int16 typ_len = 0;
		bool typ_by_val = false;
		get_typlenbyval(typid, &typ_len, &typ_by_val);
		if (!datumIsEqual(ws->rows[left].values[attno - 1],
				  ws->rows[right].values[attno - 1],
				  typ_by_val,
				  typ_len)) {
			return true;
		}
	}
	return false;
}

static int64 timeflux_window_arg_to_int64(TimeFluxWindowFuncSpec* spec, TimeFluxWindowBufferedRow* row)
{
	if (spec->arg_attno <= 0 || row->isnull[spec->arg_attno - 1]) {
		return 0;
	}
	Datum value = row->values[spec->arg_attno - 1];
	if (spec->arg_type == INT2OID) {
		return (int64)DatumGetInt16(value);
	}
	if (spec->arg_type == INT4OID) {
		return (int64)DatumGetInt32(value);
	}
	return (int64)DatumGetInt64(value);
}

static Datum timeflux_int64_to_window_result(int64 value, Oid result_type)
{
	if (result_type == INT2OID) {
		return Int16GetDatum((int16)value);
	}
	if (result_type == INT4OID) {
		return Int32GetDatum((int32)value);
	}
	return Int64GetDatum(value);
}

static void timeflux_compute_window_results(TimeFluxWindowState* ws)
{
	if (ws == NULL || ws->row_count <= 0 || ws->func_specs == NIL) {
		return;
	}
	ListCell* lc = NULL;
	foreach (lc, ws->func_specs) {
		TimeFluxWindowFuncSpec* spec = (TimeFluxWindowFuncSpec*)lfirst(lc);
		int64 running_sum = 0;
		int64 running_count = 0;
		int partition_start = 0;
		for (int i = 0; i < ws->row_count; i++) {
			if (i == 0 || timeflux_window_partition_changed(ws, i - 1, i)) {
				running_sum = 0;
				running_count = 0;
				partition_start = i;
			}

			int64 add_value = 0;
			bool add_valid = true;
			if (spec->kind == TF_WIN_AGG_SUM || spec->kind == TF_WIN_AGG_AVG ||
				spec->kind == TF_WIN_AGG_MIN || spec->kind == TF_WIN_AGG_MAX) {
				add_valid = !ws->rows[i].isnull[spec->arg_attno - 1];
				add_value = timeflux_window_arg_to_int64(spec, &ws->rows[i]);
			} else if (spec->arg_attno > 0) {
				add_valid = !ws->rows[i].isnull[spec->arg_attno - 1];
				add_value = 1;
			} else {
				add_value = 1;
			}
			if (add_valid) {
				running_sum += add_value;
				running_count++;
			}

			if (!ws->priv.start_unbounded) {
				int drop_idx = i - (int)ws->priv.start_offset - 1;
				if (drop_idx >= partition_start) {
					int64 drop_value = 0;
					bool drop_valid = true;
					if (spec->kind == TF_WIN_AGG_SUM || spec->kind == TF_WIN_AGG_AVG) {
						drop_valid = !ws->rows[drop_idx].isnull[spec->arg_attno - 1];
						drop_value = timeflux_window_arg_to_int64(spec, &ws->rows[drop_idx]);
					} else if (spec->arg_attno > 0) {
						drop_valid = !ws->rows[drop_idx].isnull[spec->arg_attno - 1];
						drop_value = 1;
					} else {
						drop_value = 1;
					}
					if (drop_valid) {
						running_sum -= drop_value;
						running_count--;
					}
				}
			}

			int out_idx = spec->resno - 1;
			if (spec->kind == TF_WIN_AGG_SUM) {
				ws->rows[i].out_isnull[out_idx] = (running_count == 0);
				ws->rows[i].out_values[out_idx] =
					(running_count == 0) ? (Datum)0 : Int64GetDatum(running_sum);
			} else if (spec->kind == TF_WIN_AGG_AVG) {
				ws->rows[i].out_isnull[out_idx] = (running_count == 0);
				if (running_count == 0) {
					ws->rows[i].out_values[out_idx] = (Datum)0;
				} else {
					double avg = (double)running_sum / (double)running_count;
					ws->rows[i].out_values[out_idx] = (spec->result_type == FLOAT8OID) ?
						Float8GetDatum(avg) :
						DirectFunctionCall1(float8_numeric, Float8GetDatum(avg));
				}
			} else if (spec->kind == TF_WIN_AGG_MIN || spec->kind == TF_WIN_AGG_MAX) {
				bool found = false;
				int64 extreme = 0;
				int frame_start = partition_start;
				if (!ws->priv.start_unbounded) {
					int candidate = i - (int)ws->priv.start_offset;
					if (candidate > frame_start) {
						frame_start = candidate;
					}
				}
				for (int j = frame_start; j <= i; j++) {
					if (ws->rows[j].isnull[spec->arg_attno - 1]) {
						continue;
					}
					int64 value = timeflux_window_arg_to_int64(spec, &ws->rows[j]);
					if (!found ||
						(spec->kind == TF_WIN_AGG_MIN && value < extreme) ||
						(spec->kind == TF_WIN_AGG_MAX && value > extreme)) {
						extreme = value;
						found = true;
					}
				}
				ws->rows[i].out_isnull[out_idx] = !found;
				ws->rows[i].out_values[out_idx] =
					found ? timeflux_int64_to_window_result(extreme, spec->result_type) : (Datum)0;
			} else {
				ws->rows[i].out_isnull[out_idx] = false;
				ws->rows[i].out_values[out_idx] = Int64GetDatum(running_count);
			}
		}
	}
}

static bool timeflux_materialize_window(TimeFluxWindowState* ws, ExtensiblePlanState* node)
{
	if (ws == NULL || node == NULL || ws->materialized) {
		return true;
	}
	TimeFluxExtensibleState* st = (TimeFluxExtensibleState*)node;
	ExtensiblePlan* eplan = (ExtensiblePlan*)node->ss.ps.plan;
	if (st->ps == NULL || ws->child_desc == NULL || ws->output_desc == NULL) {
		return false;
	}

	timeflux_prepare_window_specs(ws, eplan->extensible_plan_tlist);
	for (;;) {
		TupleTableSlot* child_slot = ExecProcNode(st->ps);
		if (TupIsNull(child_slot)) {
			break;
		}
		if (ws->row_count >= ws->row_capacity) {
			int new_capacity = (ws->row_capacity == 0) ? 128 : ws->row_capacity * 2;
			TimeFluxWindowBufferedRow* new_rows =
				(TimeFluxWindowBufferedRow*)palloc0(sizeof(TimeFluxWindowBufferedRow) * new_capacity);
			if (ws->rows != NULL && ws->row_count > 0) {
				memcpy_s(new_rows,
					sizeof(TimeFluxWindowBufferedRow) * new_capacity,
					ws->rows,
					sizeof(TimeFluxWindowBufferedRow) * ws->row_count);
			}
			ws->rows = new_rows;
			ws->row_capacity = new_capacity;
		}
		TimeFluxWindowBufferedRow* row = &ws->rows[ws->row_count];
		row->values = (Datum*)palloc0(sizeof(Datum) * ws->child_desc->natts);
		row->isnull = (bool*)palloc0(sizeof(bool) * ws->child_desc->natts);
		row->out_values = (Datum*)palloc0(sizeof(Datum) * ws->output_desc->natts);
		row->out_isnull = (bool*)palloc0(sizeof(bool) * ws->output_desc->natts);

		for (int i = 0; i < ws->child_desc->natts; i++) {
			bool isnull = false;
			Datum value = tableam_tslot_getattr(child_slot, i + 1, &isnull);
			row->isnull[i] = isnull;
			row->values[i] = timeflux_copy_slot_datum(value, isnull, ws->child_desc->attrs[i].atttypid);
		}

		ListCell* lc = NULL;
		foreach (lc, eplan->extensible_plan_tlist) {
			TargetEntry* tle = (TargetEntry*)lfirst(lc);
			if (tle == NULL || tle->resjunk || tle->resno <= 0 || tle->resno > ws->output_desc->natts) {
				continue;
			}
			int out_idx = tle->resno - 1;
			if (IsA((Node*)tle->expr, Var)) {
				Var* v = (Var*)tle->expr;
				int attno = v->varattno;
				if (attno > 0 && attno <= ws->child_desc->natts) {
					row->out_isnull[out_idx] = row->isnull[attno - 1];
					row->out_values[out_idx] =
						timeflux_copy_slot_datum(row->values[attno - 1],
							row->isnull[attno - 1],
							ws->child_desc->attrs[attno - 1].atttypid);
				}
			} else {
				row->out_isnull[out_idx] = true;
			}
		}
		ws->row_count++;
	}

	timeflux_compute_window_results(ws);
	ws->materialized = true;
	ws->next_row = 0;
	return true;
}

static TupleTableSlot* timeflux_exec_wrapper(ExtensiblePlanState* node)
{
	TimeFluxExtensibleState* st = (TimeFluxExtensibleState*)node;
	if (st->ps == NULL) {
		return NULL;
	}

	/*
	 * TimeRangeScan execution path:
	 * - pull tuples from child
	 * - apply extracted range predicate at runtime
	 * - return first matching tuple
	 * This keeps correctness while enabling deterministic pruning behavior.
	 */
	if (strcmp(node->methods->ExtensibleName, TIMEFLUX_RANGE_SCAN_NAME) == 0) {
		TimeFluxRangeState* rs = (TimeFluxRangeState*)node;
		if (rs->has_partition_pruning) {
			return ExecProcNode(st->ps);
		}
		for (;;) {
			TupleTableSlot* child_slot = ExecProcNode(st->ps);
			if (TupIsNull(child_slot) || !rs->has_range || rs->time_attno <= 0) {
				return child_slot;
			}
			bool isnull = false;
			Datum value = tableam_tslot_getattr(child_slot, rs->time_attno, &isnull);
			rs->debug_rows_seen++;
			if (timeflux_value_matches_range(value, isnull, rs)) {
				return child_slot;
			}
		}
	}

	if (strcmp(node->methods->ExtensibleName, TIMEFLUX_WINDOW_AGG_NAME) == 0) {
		TimeFluxWindowState* ws = (TimeFluxWindowState*)node;
		if (ws->priv.timeflux_fastpath) {
			if (!timeflux_materialize_window(ws, node) || ws->next_row >= ws->row_count) {
				return NULL;
			}
			TupleTableSlot* result_slot = node->ss.ps.ps_ResultTupleSlot;
			(void)ExecClearTuple(result_slot);
			TimeFluxWindowBufferedRow* row = &ws->rows[ws->next_row++];
			for (int i = 0; i < ws->output_desc->natts; i++) {
				result_slot->tts_values[i] = row->out_values[i];
				result_slot->tts_isnull[i] = row->out_isnull[i];
			}
			return ExecStoreVirtualTuple(result_slot);
		}
	}

	/* WindowAgg and other wrappers keep child execution semantics. */
	TupleTableSlot* child_slot = ExecProcNode(st->ps);
	if (TupIsNull(child_slot) || node->ss.ps.ps_ProjInfo == NULL) {
		return child_slot;
	}

	ExprContext* econtext = node->ss.ps.ps_ExprContext;
	ExprDoneCond is_done;
	ResetExprContext(econtext);
	econtext->ecxt_scantuple = child_slot;
	return ExecProject(node->ss.ps.ps_ProjInfo, &is_done);
}

static void timeflux_end_wrapper(ExtensiblePlanState* node)
{
	ListCell* lc = NULL;
	foreach (lc, node->extensible_ps) {
		PlanState* ps = (PlanState*)lfirst(lc);
		ExecEndNode(ps);
	}
	node->extensible_ps = NIL;
}

static void timeflux_rescan_wrapper(ExtensiblePlanState* node)
{
	if (strcmp(node->methods->ExtensibleName, TIMEFLUX_WINDOW_AGG_NAME) == 0) {
		TimeFluxWindowState* ws = (TimeFluxWindowState*)node;
		ws->materialized = false;
		ws->next_row = 0;
		ws->row_count = 0;
		ws->row_capacity = 0;
		ws->rows = NULL;
	}
	ListCell* lc = NULL;
	foreach (lc, node->extensible_ps) {
		PlanState* ps = (PlanState*)lfirst(lc);
		ExecReScan(ps);
	}
}

/*
 * Chain-safe hook installer.
 * If another plugin replaces our hooks, keep it as previous hook and reattach.
 */
static void timeflux_install_hooks(bool log_rechain)
{
	if (set_rel_pathlist_hook != timeflux_set_rel_pathlist) {
		if (log_rechain) {
			TF_LOG_TRACE(
				"[timeflux][hooks] set_rel_pathlist rechain old=%p new=%p",
				(void*)set_rel_pathlist_hook,
				(void*)timeflux_set_rel_pathlist);
		}
		g_prev_set_rel_pathlist_hook = set_rel_pathlist_hook;
		set_rel_pathlist_hook = timeflux_set_rel_pathlist;
	}
	if (planner_hook != timeflux_planner_hook) {
		if (log_rechain) {
			TF_LOG_TRACE(
				"[timeflux][hooks] planner rechain old=%p new=%p",
				(void*)planner_hook,
				(void*)timeflux_planner_hook);
		}
		g_prev_planner_hook = (planner_hook == timeflux_planner_hook) ? NULL : planner_hook;
		planner_hook = timeflux_planner_hook;
	}
	if (u_sess != NULL) {
		if (u_sess->hook_cxt.plannerHook != (void*)timeflux_planner_hook) {
			if (log_rechain) {
				TF_LOG_TRACE(
					"[timeflux][hooks] session planner rechain old=%p new=%p",
					(void*)u_sess->hook_cxt.plannerHook,
					(void*)timeflux_planner_hook);
			}
			g_prev_session_planner_hook =
				(u_sess->hook_cxt.plannerHook == (void*)timeflux_planner_hook) ?
				NULL : (planner_hook_type)u_sess->hook_cxt.plannerHook;
			u_sess->hook_cxt.plannerHook = (void*)timeflux_planner_hook;
		} else if (log_rechain) {
			TF_LOG_TRACE("[timeflux][hooks] session planner already installed");
		}
	} else if (log_rechain) {
		TF_LOG_TRACE("[timeflux][hooks] session planner skip: u_sess is NULL");
	}
	g_timeflux_hooks_installed = true;
}

static void timeflux_init_once(bool log_rechain)
{
	/*
	 * GUCs are registered directly in _PG_init (before this function).
	 * Here we only handle one-time subsystem initialisation and hooks.
	 */

	if (!g_timeflux_initialized) {
		timeflux_predictor_init();
		timeflux_storage_init();
		timeflux_mot_init();
		g_timeflux_initialized = true;
	}

	timeflux_install_hooks(log_rechain);

	if (GetExtensiblePlanMethods(TIMEFLUX_RANGE_SCAN_NAME, true) == NULL) {
		RegisterExtensiblePlanMethods(&g_timeflux_range_plan_methods);
	}
	if (GetExtensiblePlanMethods(TIMEFLUX_WINDOW_AGG_NAME, true) == NULL) {
		RegisterExtensiblePlanMethods(&g_timeflux_window_plan_methods);
	}
}

extern "C" void _PG_init(void)
{
	/* ── GUC registration (unconditional, like the old working code) ── */
	if (!timeflux_guc_exists("timeflux.window_mode")) {
		DefineCustomEnumVariable("timeflux.window_mode",
			"TimeFlux window execution mode",
			"wrapper: use ExtensiblePlan wrapper; kernel_fastpath: use native WindowAgg/VecWindowAgg.",
			&g_timeflux_window_mode,
			TF_WINDOW_MODE_KERNEL_FASTPATH,
			g_timeflux_window_mode_options,
			PGC_USERSET,
			0,
			NULL,
			NULL,
			NULL);
	}
	if (!timeflux_guc_exists("timeflux.range_mode")) {
		DefineCustomEnumVariable("timeflux.range_mode",
			"TimeFlux range execution mode",
			"Only pruning_only is supported: rely on native pruningInfo+PartIterator path.",
			&g_timeflux_range_mode,
			TF_RANGE_MODE_PRUNING_ONLY,
			g_timeflux_range_mode_options,
			PGC_USERSET,
			0,
			NULL,
			NULL,
			NULL);
	}
	g_timeflux_guc_defined = true;

	/* Idempotent + rechain-safe hook registration. */
	TF_LOG_INFO("timeflux plugin loaded!");
	timeflux_init_once(true);
}

extern "C" void _PG_fini(void)
{
	if (!g_timeflux_initialized && !g_timeflux_hooks_installed) {
		TF_LOG_TRACE("timeflux plugin not initialized, skip fini");
		return;
	}

	if (g_timeflux_initialized) {
		timeflux_mot_fini();
		timeflux_storage_fini();
		timeflux_predictor_fini();
		g_timeflux_initialized = false;
	}

	/* Only restore hooks when this extension currently owns hook entry points. */
	if (!g_timeflux_hooks_installed) {
		TF_LOG_TRACE("timeflux hooks not installed, skip hook restore");
		return;
	}
	TF_LOG_INFO("timeflux plugin unloaded!");
	if (set_rel_pathlist_hook == timeflux_set_rel_pathlist) {
		set_rel_pathlist_hook = g_prev_set_rel_pathlist_hook;
	} else {
		TF_LOG_TRACE("[timeflux][hooks] skip restore set_rel_pathlist: overwritten by others");
	}
	if (planner_hook == timeflux_planner_hook) {
		planner_hook = g_prev_planner_hook;
	} else {
		TF_LOG_TRACE("[timeflux][hooks] skip restore planner: overwritten by others");
	}
	if (u_sess != NULL && u_sess->hook_cxt.plannerHook == timeflux_planner_hook) {
		u_sess->hook_cxt.plannerHook = (void*)g_prev_session_planner_hook;
	} else if (u_sess != NULL) {
		TF_LOG_TRACE("[timeflux][hooks] skip restore session planner: overwritten by others");
	}
	g_timeflux_hooks_installed = false;
}
