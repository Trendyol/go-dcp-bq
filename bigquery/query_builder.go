package bigquery

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/Trendyol/go-dcp-bq/config"
)

var validIdentifier = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9_-]*$`)

// ValidateIdentifier verifies that a BigQuery project, dataset, table, or column identifier is safe.
func ValidateIdentifier(name string) error {
	if !validIdentifier.MatchString(name) {
		return fmt.Errorf("invalid BigQuery identifier: %q", name)
	}
	return nil
}

func quoteIdentifier(name string) (string, error) {
	if err := ValidateIdentifier(name); err != nil {
		return "", err
	}
	return "`" + name + "`", nil
}

func quoteTableRef(fullName string) (string, error) {
	parts := strings.Split(fullName, ".")
	if len(parts) != 3 {
		return "", fmt.Errorf("invalid BigQuery table name %q: expected project.dataset.table", fullName)
	}
	quoted := make([]string, 3)
	for i, p := range parts {
		q, err := quoteIdentifier(p)
		if err != nil {
			return "", err
		}
		quoted[i] = q
	}
	return strings.Join(quoted, "."), nil
}

// BuildMergeQuery builds an atomic MERGE statement that deduplicates the staging table
// by (__cb_key, __cb_seq DESC) using ROW_NUMBER() and applies both DELETE and UPSERT operations
// into the target table without requiring early flushes on repeated hot keys.
func BuildMergeQuery(project, dataset, table, sourceTable string, columns []string) (string, error) {
	targetRef, err := NewIdentifier(project, dataset, table).QuotedTableId()
	if err != nil {
		return "", err
	}
	sourceRef, err := quoteTableRef(sourceTable)
	if err != nil {
		return "", err
	}

	subquery := fmt.Sprintf(
		"(\n"+
			"  SELECT * EXCEPT(`__cb_row_num`) FROM (\n"+
			"    SELECT *,\n"+
			"      ROW_NUMBER() OVER (PARTITION BY `%s` ORDER BY `%s` DESC) AS `__cb_row_num`\n"+
			"    FROM %s\n"+
			"  )\n"+
			"  WHERE `__cb_row_num` = 1\n"+
			")",
		config.CBKey,
		config.CBSeq,
		sourceRef,
	)

	return buildMergeSQL(targetRef, subquery, columns)
}

// BuildDirectMergeQuery builds an atomic single-scan MERGE statement from a deduplicated staging table
// (guaranteed unique per __cb_key) into the target table, handling both DELETE and UPSERT operations.
func BuildDirectMergeQuery(project, dataset, table, sourceTable string, columns []string) (string, error) {
	targetRef, err := NewIdentifier(project, dataset, table).QuotedTableId()
	if err != nil {
		return "", err
	}
	sourceRef, err := quoteTableRef(sourceTable)
	if err != nil {
		return "", err
	}
	return buildMergeSQL(targetRef, sourceRef, columns)
}

// BuildStagingDedupQuery deletes older duplicate __cb_key rows from a staging table in place,
// retaining only the row with the highest __cb_seq per key. Used as a fallback on endpoints
// that require single-table MERGE sources (such as bigquery-emulator).
func BuildStagingDedupQuery(sourceTable string) (string, error) {
	sourceRef, err := quoteTableRef(sourceTable)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(
		"DELETE FROM %s WHERE `%s` NOT IN (SELECT MAX(`%s`) FROM %s GROUP BY `%s`)",
		sourceRef,
		config.CBSeq,
		config.CBSeq,
		sourceRef,
		config.CBKey,
	), nil
}

// BuildQuery builds an atomic MERGE query that deduplicates a staging table by (__cb_key, __cb_seq DESC)
// and applies both DELETE and UPSERT operations into the target table.
// Preserved for backward compatibility; panics on invalid identifiers.
func BuildQuery(project, dataset, table, sourceTable string, columns []string) string {
	query, err := BuildMergeQuery(project, dataset, table, sourceTable, columns)
	if err != nil {
		panic(err.Error())
	}
	return query
}

func buildMergeSQL(targetRef, sourceExpr string, columns []string) (string, error) {
	setClauses := make([]string, 0, len(columns))
	insertCols := make([]string, 0, len(columns)+1)
	insertVals := make([]string, 0, len(columns)+1)

	quotedKey := "`" + config.CBKey + "`"
	insertCols = append(insertCols, quotedKey)
	insertVals = append(insertVals, "S."+quotedKey)

	for _, col := range columns {
		if col == config.CBKey || col == config.OperationType || col == config.EventTime || col == config.CBSeq {
			continue
		}
		safe, err := quoteIdentifier(col)
		if err != nil {
			return "", err
		}
		setClauses = append(setClauses, fmt.Sprintf("%s = S.%s", safe, safe))
		insertCols = append(insertCols, safe)
		insertVals = append(insertVals, "S."+safe)
	}

	var b strings.Builder
	fmt.Fprintf(&b, "MERGE INTO %s AS T\n", targetRef)
	fmt.Fprintf(&b, "USING %s AS S\n", sourceExpr)
	fmt.Fprintf(&b, "ON T.%s = S.%s\n", quotedKey, quotedKey)
	fmt.Fprintf(&b, "WHEN MATCHED AND S.`%s` = '%s' THEN\n  DELETE\n", config.OperationType, OperationDelete)
	if len(setClauses) > 0 {
		fmt.Fprintf(&b, "WHEN MATCHED AND S.`%s` = '%s' THEN\n  UPDATE SET %s\n",
			config.OperationType, OperationUpsert, strings.Join(setClauses, ", "))
	}
	fmt.Fprintf(&b, "WHEN NOT MATCHED AND S.`%s` = '%s' THEN\n  INSERT (%s)\n  VALUES (%s)",
		config.OperationType, OperationUpsert, strings.Join(insertCols, ", "), strings.Join(insertVals, ", "))
	return b.String(), nil
}
