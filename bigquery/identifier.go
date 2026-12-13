package bigquery

import "fmt"

type Identifier struct {
	ProjectId string
	DatasetId string
	TableName string
}

func NewIdentifier(projectId, datasetId, tableName string) *Identifier {
	return &Identifier{ProjectId: projectId, DatasetId: datasetId, TableName: tableName}
}

func (i *Identifier) ToTableId() string {
	return fmt.Sprintf("%s.%s.%s", i.ProjectId, i.DatasetId, i.TableName)
}

// Validate checks that ProjectId, DatasetId, and TableName are valid BigQuery identifiers.
func (i *Identifier) Validate() error {
	if err := ValidateIdentifier(i.ProjectId); err != nil {
		return fmt.Errorf("invalid projectId: %w", err)
	}
	if err := ValidateIdentifier(i.DatasetId); err != nil {
		return fmt.Errorf("invalid datasetId: %w", err)
	}
	if err := ValidateIdentifier(i.TableName); err != nil {
		return fmt.Errorf("invalid tableName: %w", err)
	}
	return nil
}

// QuotedTableId returns a backtick-escaped BigQuery table reference (`project`.`dataset`.`table`).
func (i *Identifier) QuotedTableId() (string, error) {
	if err := i.Validate(); err != nil {
		return "", err
	}
	return fmt.Sprintf("`%s`.`%s`.`%s`", i.ProjectId, i.DatasetId, i.TableName), nil
}
