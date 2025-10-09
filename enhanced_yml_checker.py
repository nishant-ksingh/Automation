#!/usr/bin/env python3
"""
Enhanced DBT YAML Quality Checker and Description Updater
========================================================

This script validates DBT model YAML files against naming conventions and best practices,
and can also update column descriptions for predefined standard columns.

Features:
- All original validation checks (naming conventions, documentation quality, etc.)
- Update predefined column descriptions with standard definitions
- Create backups before making changes
- Detailed reporting of violations and updates
"""

import yaml
import sys
import re
import shutil
from pathlib import Path
from datetime import datetime
import argparse

def load_yml(file_path):
    """Load YAML file."""
    with open(file_path, 'r') as f:
        return yaml.safe_load(f)

def save_yml(file_path, data):
    """Save YAML file with proper DBT-style formatting."""
    
    def format_yaml_content(data):
        """Custom YAML formatter for DBT schema files."""
        lines = []
        lines.append("version: 2")
        lines.append("")
        lines.append("models:")
        
        models = data.get('models', [])
        for i, model in enumerate(models):
            lines.append(f"  - name: {model['name']}")
            
            # Model description
            if 'description' in model:
                desc = model['description'].strip()
                lines.append(f"    description: {desc}")
            
            # Columns
            if 'columns' in model and model['columns']:
                lines.append("")  # Blank line before columns
                lines.append("    columns:")
                
                for j, col in enumerate(model['columns']):
                    if j > 0:  # Add blank line between columns
                        lines.append("")
                    
                    lines.append(f"      - name: {col['name']}")
                    
                    if 'description' in col:
                        desc = col['description'].strip()
                        lines.append(f"        description: {desc}")
                    
                    if 'data_type' in col:
                        lines.append(f"        data_type: {col['data_type']}")
                    
                    if 'data_tests' in col and col['data_tests']:
                        lines.append("        data_tests:")
                        for test in col['data_tests']:
                            lines.append(f"        - {test}")
            
            # Add blank line after each model (except last)
            if i < len(models) - 1:
                lines.append("")
        
        return '\n'.join(lines) + '\n'
    
    # Generate formatted content
    formatted_content = format_yaml_content(data)
    
    # Write to file
    with open(file_path, 'w') as f:
        f.write(formatted_content)

def create_backup(file_path):
    """Create backup of original file."""
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup_path = Path(file_path).with_suffix(f".{timestamp}.backup.yml")
    shutil.copy2(file_path, backup_path)
    print(f"📋 Backup created: {backup_path}")
    return backup_path

def update_predefined_descriptions(yml_data, file_path):
    """Update descriptions for predefined standard columns."""
    
    # Predefined column descriptions (same as in matillion_to_dbt_agent.py)
    predefined_descriptions = {
        'customer_code': 'The unique customer identification code',
        'provider_id': 'The unique identifier for the healthcare provider',
        'event_name': 'The name of the event being tracked',
        'user_id': 'The unique identifier for the user',
        'event_time': 'The timestamp when the event occurred',
        'tracking_token': 'The unique token used for tracking user sessions',
        'kloggyr_pk': 'The primary key for Kloggyr logging system',
        'name': 'The display name of the entity',
        'product_name': 'The name of the product or service',
        'event_data': 'JSON or structured data containing event details',
        'message': 'The log message or event description',
        'filename': 'The name of the file being processed',
        'host': 'The hostname or server where the event originated',
        'deployment': 'The deployment environment (prod, dev, staging)',
        'hungarian_typed': 'Hungarian notation type indicator',
        'level': 'The log level or severity of the event',
        'referrer': 'The URL or source that referred to this page/action',
        'npi': 'National Provider Identifier for healthcare providers',
        'utm_param': 'UTM tracking parameters for marketing attribution',
        'new': 'Indicates whether this is a new record or entity',
        'last_name': 'The last name or surname of the person',
        'first_name': 'The first name or given name of the person',
        'loaded_at': 'The timestamp when this record was loaded into the system'
    }
    
    updates_made = 0
    updated_columns = []
    
    if not yml_data or 'models' not in yml_data:
        return yml_data, updates_made, updated_columns
    
    models = yml_data.get('models', [])
    if not isinstance(models, list):
        return yml_data, updates_made, updated_columns
    
    for model in models:
        if not isinstance(model, dict) or 'columns' not in model:
            continue
            
        model_name = model.get('name', 'unknown')
        columns = model.get('columns', [])
        
        if not isinstance(columns, list):
            continue
        
        for column in columns:
            if not isinstance(column, dict) or 'name' not in column:
                continue
            
            column_name = column['name'].lower()
            
            # Check if this column has a predefined description
            if column_name in predefined_descriptions:
                old_description = column.get('description', 'No description')
                new_description = predefined_descriptions[column_name]
                
                # Always update/add the predefined description
                column['description'] = new_description
                updates_made += 1
                updated_columns.append({
                    'model': model_name,
                    'column': column_name,
                    'old_description': old_description,
                    'new_description': new_description
                })
    
    return yml_data, updates_made, updated_columns

def find_columns_named_id(yml_data):
    """Find columns named 'id'."""
    id_columns = []
    for model in yml_data.get('models', []):
        for col in model.get('columns', []):
            if col['name'].lower() == 'id':
                id_columns.append({'model': model['name'], 'column': col['name']})
    return id_columns

def check_date_columns(yml_data):
    """Check date/timestamp columns naming conventions."""
    violations = []
    for model in yml_data.get('models', []):
        for col in model.get('columns', []):
            dtype = col.get('data_type', '').lower()
            if dtype in ['date', 'timestamp', 'datetime', 'timestamp without time zone', 'timestamp with time zone']:
                if not (col['name'].endswith('_at') or col['name'].endswith('_date')):
                    violations.append({'model': model['name'], 'column': col['name'], 'data_type': dtype})
    return violations

def check_boolean_columns(yml_data):
    """Check boolean columns naming conventions."""
    violations = []
    for model in yml_data.get('models', []):
        for col in model.get('columns', []):
            dtype = col.get('data_type', '').lower()
            if dtype in ['bool', 'boolean']:
                if not (col['name'].startswith('is_') or col['name'].startswith('has_')):
                    violations.append({'model': model['name'], 'column': col['name'], 'data_type': dtype})
    return violations

def check_meaningful_descriptions(yml_data):
    """Check for meaningful descriptions."""
    violations = []
    generic_phrases = [
        'unique identifier', 'the id', 'the name', 'the code', 'the description',
        'holds', 'contains', 'table', 'information', 'data', 'value', 'field', 'record',
        'associated', 'related', 'for the', 'of the', 'with the', 'to the', 'from the',
        'is the', 'this is', 'this table', 'this model', 'this column', 'this field',
    ]
    
    def is_meaningful(desc):
        if not desc or len(desc.strip()) < 30:
            return False
        desc_lower = desc.strip().lower()
        # Check for too many generic phrases
        generic_count = sum(1 for phrase in generic_phrases if phrase in desc_lower)
        # If more than 2 generic phrases, not meaningful
        if generic_count > 2:
            return False
        return True
    
    for model in yml_data.get('models', []):
        # Check model description
        model_desc = model.get('description', '')
        if not is_meaningful(model_desc):
            violations.append({'model': model['name'], 'level': 'model', 'description': model_desc})
        
        # Check column descriptions
        for col in model.get('columns', []):
            col_desc = col.get('description', '')
            if not is_meaningful(col_desc):
                violations.append({'model': model['name'], 'level': 'column', 'column': col['name'], 'description': col_desc})
    
    return violations

def check_model_naming(yml_data):
    """Check model naming conventions."""
    violations = []
    snake_case = re.compile(r'^[a-z0-9_]+$')
    
    for model in yml_data.get('models', []):
        name = model['name']
        # Plural check (ends with 's')
        if not name.endswith('s'):
            violations.append({'model': name, 'issue': 'Model name is not plural'})
        # No dots
        if '.' in name:
            violations.append({'model': name, 'issue': 'Model name contains dot (.)'})
        # Snake case
        if not snake_case.match(name):
            violations.append({'model': name, 'issue': 'Model name is not snake_case'})
    
    return violations

def check_primary_key(yml_data):
    """Check primary key conventions - looks for common ID patterns."""
    violations = []
    for model in yml_data.get('models', []):
        model_name = model['name']
        
        # Skip intermediate and mart models - they often don't have simple primary keys
        if model_name.startswith('int_') or model_name.startswith('dim_') or model_name.startswith('fact_'):
            continue
            
        # Look for any column that ends with '_id' or is named 'id'
        id_columns = []
        for col in model.get('columns', []):
            col_name = col['name'].lower()
            if col_name == 'id' or col_name.endswith('_id'):
                id_columns.append(col)
        
        # Check if we found any potential primary keys
        if not id_columns:
            violations.append({'model': model_name, 'issue': 'No primary key column found (no columns ending with _id or named id)'})
        else:
            # Check if any of the ID columns have proper data tests
            has_pk_tests = False
            for col in id_columns:
                tests = col.get('data_tests', [])
                if isinstance(tests, list) and ('unique' in tests or 'not_null' in tests):
                    has_pk_tests = True
                    break
            
            if not has_pk_tests:
                id_col_names = [col['name'] for col in id_columns]
                violations.append({
                    'model': model_name, 
                    'issue': f"ID columns found ({', '.join(id_col_names)}) but none have primary key data tests (unique, not_null)"
                })
    
    return violations

def check_no_abbreviations(yml_data):
    """Check for abbreviations in column names."""
    violations = []
    # Add more abbreviations as needed
    abbreviations = ['cust', 'usr', 'mgr', 'acct', 'amt', 'qty', 'num', 'dt', 'desc', 'addr', 'ph', 'tel', 'amt', 'bal', 'ord', 'prod', 'inv', 'pmt', 'txn', 'ref', 'stat', 'cfg', 'opt', 'grp', 'meta', 'idx', 'col', 'fld', 'rec', 'val', 'prc', 'pg', 'pl', 'pm', 'pma']
    
    for model in yml_data.get('models', []):
        for col in model.get('columns', []):
            for abbr in abbreviations:
                if re.search(rf'(^|_)({abbr})(_|$)', col['name']):
                    violations.append({'model': model['name'], 'column': col['name'], 'issue': f"Column name contains abbreviation '{abbr}'"})
    
    return violations

def check_reserved_words(yml_data):
    """Check for SQL reserved words in column names."""
    violations = []
    # Common SQL reserved words
    reserved_words = set([
        'select', 'from', 'where', 'join', 'on', 'group', 'order', 'by', 'having', 'limit', 'offset',
        'union', 'all', 'insert', 'update', 'delete', 'create', 'drop', 'alter', 'table', 'view', 'index',
        'primary', 'key', 'foreign', 'constraint', 'unique', 'not', 'null', 'default', 'as', 'and', 'or',
        'case', 'when', 'then', 'else', 'end', 'into', 'values', 'set', 'with', 'distinct', 'exists',
        'in', 'is', 'like', 'between', 'true', 'false', 'int', 'integer', 'bigint', 'smallint', 'decimal',
        'numeric', 'real', 'double', 'precision', 'float', 'char', 'varchar', 'text', 'date', 'timestamp',
        'time', 'interval', 'boolean', 'array', 'json', 'jsonb', 'super', 'case', 'if', 'else', 'then',
        'user', 'password', 'database', 'schema', 'column', 'row', 'rows', 'grant', 'revoke', 'role', 'transaction',
        'commit', 'rollback', 'savepoint', 'lock', 'unlogged', 'temporary', 'temp', 'current', 'session', 'local',
        'global', 'identity', 'sequence', 'next', 'currval', 'lastval', 'minvalue', 'maxvalue', 'cycle', 'owned'
    ])
    
    for model in yml_data.get('models', []):
        for col in model.get('columns', []):
            if col['name'].lower() in reserved_words:
                violations.append({'model': model['name'], 'column': col['name'], 'issue': 'Column name is a reserved word'})
    
    return violations

def check_snake_case_columns(yml_data):
    """Check snake_case for column names."""
    violations = []
    snake_case = re.compile(r'^[a-z0-9_]+$')
    
    for model in yml_data.get('models', []):
        for col in model.get('columns', []):
            if not snake_case.match(col['name']):
                violations.append({'model': model['name'], 'column': col['name'], 'issue': 'Column name is not snake_case'})
    
    return violations

def print_validation_results(yml_path, id_columns, date_violations, bool_violations, desc_violations, 
                           model_naming_violations, pk_violations, abbr_violations, 
                           reserved_violations, snake_case_violations):
    """Print all validation results."""
    
    print(f"\n{'='*80}")
    print(f"VALIDATION RESULTS for: {yml_path}")
    print(f"{'='*80}")

    print("\n=== Model naming violations (plural, underscores, snake_case) ===")
    if model_naming_violations:
        for item in model_naming_violations:
            print(f"❌ Model: {item['model']}, Issue: {item['issue']}")
    else:
        print("✅ None found.")

    print("\n=== Primary key violations ===")
    if pk_violations:
        for item in pk_violations:
            print(f"❌ Model: {item['model']}, Issue: {item['issue']}")
    else:
        print("✅ None found.")

    print("\n=== Abbreviation/alias violations in column names ===")
    if abbr_violations:
        for item in abbr_violations:
            print(f"❌ Model: {item['model']}, Column: {item['column']}, Issue: {item['issue']}")
    else:
        print("✅ None found.")

    print("\n=== Reserved word violations in column names ===")
    if reserved_violations:
        for item in reserved_violations:
            print(f"❌ Model: {item['model']}, Column: {item['column']}, Issue: {item['issue']}")
    else:
        print("✅ None found.")

    print("\n=== Snake_case violations in column names ===")
    if snake_case_violations:
        for item in snake_case_violations:
            print(f"❌ Model: {item['model']}, Column: {item['column']}, Issue: {item['issue']}")
    else:
        print("✅ None found.")

    print("\n=== Columns named 'id' (should be more specific) ===")
    if id_columns:
        for item in id_columns:
            print(f"⚠️  Model: {item['model']}, Column: {item['column']}")
    else:
        print("✅ None found.")

    print("\n=== Date/timestamp columns not ending with _at or _date ===")
    if date_violations:
        for item in date_violations:
            print(f"❌ Model: {item['model']}, Column: {item['column']}, Data type: {item['data_type']}")
    else:
        print("✅ None found.")

    print("\n=== Boolean columns not starting with is_ or has_ ===")
    if bool_violations:
        for item in bool_violations:
            print(f"❌ Model: {item['model']}, Column: {item['column']}, Data type: {item['data_type']}")
    else:
        print("✅ None found.")

    print("\n=== Descriptions that are not meaningful (too short or too generic) ===")
    if desc_violations:
        for item in desc_violations:
            if item['level'] == 'model':
                print(f"❌ Model: {item['model']} (model description): '{item['description']}'")
            else:
                print(f"❌ Model: {item['model']}, Column: {item['column']} (column description): '{item['description']}'")
    else:
        print("✅ None found.")

def print_update_results(updated_columns):
    """Print description update results."""
    print(f"\n{'='*80}")
    print("DESCRIPTION UPDATES")
    print(f"{'='*80}")
    
    if updated_columns:
        print(f"\n✅ Updated/Added {len(updated_columns)} column descriptions:")
        for update in updated_columns:
            print(f"\n📝 Model: {update['model']}, Column: {update['column']}")
            if update['old_description'] == 'No description':
                print(f"   Added: {update['new_description']}")
            else:
                print(f"   Old: {update['old_description']}")
                print(f"   New: {update['new_description']}")
    else:
        print("\n📋 No predefined columns found to update.")

def main():
    """Main function."""
    parser = argparse.ArgumentParser(
        description="Enhanced DBT YAML Quality Checker and Description Updater"
    )
    parser.add_argument('yml_path', help='Path to the YAML file to check')
    parser.add_argument('--no-update', action='store_true', 
                       help='Skip updating descriptions for predefined columns (validation only)')
    parser.add_argument('--backup', action='store_true', 
                       help='Create backup before making changes')
    
    args = parser.parse_args()
    
    yml_path = args.yml_path
    
    # Check if file exists
    if not Path(yml_path).exists():
        print(f"❌ Error: File not found: {yml_path}")
        sys.exit(1)
    
    # Load YAML data
    try:
        yml_data = load_yml(yml_path)
    except Exception as e:
        print(f"❌ Error loading YAML file: {e}")
        sys.exit(1)
    
    # Run all validation checks
    id_columns = find_columns_named_id(yml_data)
    date_violations = check_date_columns(yml_data)
    bool_violations = check_boolean_columns(yml_data)
    desc_violations = check_meaningful_descriptions(yml_data)
    model_naming_violations = check_model_naming(yml_data)
    pk_violations = check_primary_key(yml_data)
    abbr_violations = check_no_abbreviations(yml_data)
    reserved_violations = check_reserved_words(yml_data)
    snake_case_violations = check_snake_case_columns(yml_data)
    
    # Print validation results
    print_validation_results(yml_path, id_columns, date_violations, bool_violations, desc_violations,
                           model_naming_violations, pk_violations, abbr_violations, 
                           reserved_violations, snake_case_violations)
    
    # Update descriptions by default (unless --no-update is specified)
    if not args.no_update:
        print(f"\n{'='*80}")
        print("UPDATING PREDEFINED COLUMN DESCRIPTIONS")
        print(f"{'='*80}")
        
        # Create backup if requested
        if args.backup:
            create_backup(yml_path)
        
        # Update descriptions
        updated_yml_data, updates_made, updated_columns = update_predefined_descriptions(yml_data, yml_path)
        
        if updates_made > 0:
            try:
                save_yml(yml_path, updated_yml_data)
                print(f"\n✅ Successfully updated {updates_made} column descriptions in {yml_path}")
                print_update_results(updated_columns)
            except Exception as e:
                print(f"❌ Error saving updated YAML file: {e}")
                sys.exit(1)
        else:
            print("\n📋 No predefined columns found that needed description updates.")
    
    # Summary
    total_violations = (len(model_naming_violations) + len(pk_violations) + len(abbr_violations) + 
                       len(reserved_violations) + len(snake_case_violations) + len(date_violations) + 
                       len(bool_violations) + len(desc_violations) + len(id_columns))
    
    print(f"\n{'='*80}")
    print("SUMMARY")
    print(f"{'='*80}")
    print(f"Total validation issues found: {total_violations}")
    
    if not args.no_update:
        updates_made = len([col for col in updated_columns if col]) if 'updated_columns' in locals() else 0
        print(f"Column descriptions updated: {updates_made}")
    
    if total_violations == 0:
        print("🎉 All validation checks passed!")
    else:
        print("⚠️  Please review and fix the issues above.")

if __name__ == "__main__":
    main()