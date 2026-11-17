#include "postgres.h"

#include "fmgr.h"
#include "nodes/miscnodes.h"
#include "utils/builtins.h"
#include "utils/jsonb.h"
#include "utils/memutils.h"

#include "raft_control_data_history.h"

static JsonbValue *
history_field(Jsonb *object, const char *name)
{
    JsonbValue key;
    key.type = jbvString;
    key.val.string.val = (char *) name;
    key.val.string.len = strlen(name);
    return findJsonbValueFromContainer(&object->root, JB_FOBJECT, &key);
}

static bool
history_node(JsonbValue *value, bool required, bool zero_allowed,
             uint32 target, bool *hit)
{
    char *text;
    size_t i, length;
    uint32 node = 0;
    if (!value || value->type == jbvNull) return !required;
    if (value->type == jbvString)
        text = pnstrdup(value->val.string.val, value->val.string.len);
    else if (value->type == jbvNumeric)
        text = DatumGetCString(DirectFunctionCall1(numeric_out, NumericGetDatum(value->val.numeric)));
    else return false;
    length = strlen(text);
    if (!length || length > 5 || (length > 1 && text[0] == '0')) return false;
    for (i = 0; i < length; ++i)
    {
        if (text[i] < '0' || text[i] > '9') return false;
        node = node * 10 + text[i] - '0';
    }
    if (node >= PG_UINT16_MAX || (!node && !zero_allowed)) return false;
    *hit |= node == target;
    return true;
}

static bool
history_nodes(JsonbValue *value, bool required, uint32 target, bool *hit)
{
    Jsonb *array;
    uint32 i;
    if (!value || value->type == jbvNull) return !required;
    array = JsonbValueToJsonb(value);
    if (!JB_ROOT_IS_ARRAY(array) || JB_ROOT_IS_SCALAR(array)) return false;
    for (i = 0; i < JsonContainerSize(&array->root); ++i)
        if (!history_node(getIthJsonbValueFromContainer(&array->root, i), true, false, target, hit))
            return false;
    return true;
}

bool
raft_control_data_reference(const char *operation, const char *payload,
                             uint32 target, bool *referenced)
{
    static const char *const metadata[] = {
        "OP_NOOP", "OP_CONFIG", "OP_NODE_IDENTITY", "OP_NODE_STATUS", "OP_NODE_AUTH",
        "OP_RLI_ANCHOR", "OP_FEATURE_DISABLED", "OP_DB_BIND", "OP_TABLE_ACTIVATE",
        "OP_PARTITION_DROP"
    };
    MemoryContext before, temporary;
    ErrorSaveContext error = {T_ErrorSaveContext};
    Datum parsed;
    Jsonb *object;
    uint32 i;
    bool valid = false, hit = false;

    if (!operation || !payload || !referenced || !target || target >= PG_UINT16_MAX)
        return false;
    *referenced = false;
    for (i = 0; i < lengthof(metadata); ++i)
        if (!strcmp(operation, metadata[i])) return true;
    if (strcmp(operation, "OP_GROUP_ALLOCATE") && strcmp(operation, "OP_PARTITION_PRIMARY") &&
        strcmp(operation, "OP_PARTITION_PRIMARY_BATCH") && strcmp(operation, "OP_PARTITION_SECONDARIES"))
        return false;
    before = CurrentMemoryContext;
    temporary = AllocSetContextCreate(before, "control data-reference parse", ALLOCSET_SMALL_SIZES);
    MemoryContextSwitchTo(temporary);
    /* Bad historical JSON returns false. Never ERROR out of a journal scan
     * for a malformed payload while its native descriptor lock is held. */
    if (!DirectInputFunctionCallSafe(jsonb_in, (char *) payload, InvalidOid, -1,
                                     (Node *) &error, &parsed)) goto done;
    object = DatumGetJsonbP(parsed);
    if (!JB_ROOT_IS_OBJECT(object)) goto done;
    if (!strcmp(operation, "OP_GROUP_ALLOCATE"))
        valid = history_node(history_field(object, "placement_node"), true, false, target, &hit);
    else if (!strcmp(operation, "OP_PARTITION_PRIMARY_BATCH"))
    {
        JsonbValue *rows = history_field(object, "pp");
        Jsonb *array;
        if (!rows || rows->type == jbvNull) goto done;
        array = JsonbValueToJsonb(rows);
        if (!JB_ROOT_IS_ARRAY(array) || JB_ROOT_IS_SCALAR(array)) goto done;
        valid = true;
        for (i = 0; valid && i < JsonContainerSize(&array->root); ++i)
        {
            Jsonb *row = JsonbValueToJsonb(getIthJsonbValueFromContainer(&array->root, i));
            valid = JB_ROOT_IS_ARRAY(row) && !JB_ROOT_IS_SCALAR(row) && JsonContainerSize(&row->root) == 5 &&
                history_node(getIthJsonbValueFromContainer(&row->root, 1), true, false, target, &hit) &&
                history_node(getIthJsonbValueFromContainer(&row->root, 3), false, true, target, &hit) &&
                history_nodes(getIthJsonbValueFromContainer(&row->root, 4), false, target, &hit);
        }
    }
    else
    {
        bool secondary = !strcmp(operation, "OP_PARTITION_SECONDARIES");
        bool versioned = history_field(object, "config_generation") != NULL;
        valid = history_node(history_field(object, "primary_node"), !secondary || versioned,
                               false, target, &hit) &&
                history_node(history_field(object, "old_primary_node"), false, true, target, &hit) &&
                history_nodes(history_field(object, "secondary_nodes"), secondary, target, &hit);
    }
done:
    MemoryContextSwitchTo(before);
    MemoryContextDelete(temporary);
    if (valid) *referenced = hit;
    return valid;
}
