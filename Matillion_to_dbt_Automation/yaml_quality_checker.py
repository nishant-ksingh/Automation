#!/usr/bin/env python3
"""
DBT YAML Quality Checker
========================

A comprehensive tool for validating and improving DBT YAML schema files.
This script ensures DBT models follow best practices and maintain high quality standards.

Features:
- Validates YAML files against DBT naming conventions
- Updates predefined column descriptions automatically
- Performs multiple quality checks (snake_case, reserved words, abbreviations)
- Creates backups before making changes
- Provides detailed reporting

Usage:
    python yaml_quality_checker.py --yml-path "models/staging/customer_service/_customer_service__sources.yml"
    python yaml_quality_checker.py --dbt-project-root "./dbt" --update-descriptions --create-backups
"""

import argparse
import os
import sys
import yaml
import re
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Set, Optional, Any
import logging

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('yaml_quality_checker.log'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

# Predefined descriptions for common columns
predefined_descriptions = {
    'customer_code': 'The unique customer identification code',
    'provider_id': 'The unique identifier for the healthcare provider',
    'loaded_at': 'The timestamp when this record was loaded into the system',
    'created_at': 'The timestamp when this record was created in the source system',
    'updated_at': 'The timestamp when this record was last updated in the source system',
    'id': 'The unique identifier for this record',
    'user_id': 'The unique identifier for the user',
    'email': 'The email address',
    'first_name': 'The first name of the person',
    'last_name': 'The last name of the person',
    'active': 'Indicates whether this record is currently active',
    'source_db': 'The source database from which this record originated',
    'deployment_setting': 'The deployment configuration setting',
    'user_type': 'The type or category of user',
    'emr_username': 'The username in the Electronic Medical Record system',
    'group_reserved': 'The reserved group identifier',
    'pm_id': 'The Practice Management system identifier',
    'pma_id': 'The Practice Management Analytics identifier',
    'is_kyruus_user': 'Indicates whether this is a Kyruus internal user',
    'last_refreshed_on': 'The timestamp when this data was last refreshed',
    'name': 'The name field',
    'description': 'The description field',
    'status': 'The current status',
    'delete_protected': 'Indicates whether this record is protected from deletion',
    'code': 'The unique code identifier',
    'index': 'The index value',
    'account_name': 'The name of the account',
    'account_token': 'The authentication token for the account',
    'survey_name': 'The name of the survey',
    'category_id': 'The identifier for the category',
    'is_active': 'Indicates whether this item is currently active',
    'taxycab_edition': 'The edition of the taxycab system',
    'has_hl7_feed': 'Indicates whether there is an HL7 data feed',
    'last_hl7_message_received': 'The timestamp of the last HL7 message received',
    'email_domain_whitelist': 'The list of approved email domains',
    'authentication_backend': 'The authentication system being used',
    'emr_id': 'The Electronic Medical Record system identifier',
    'is_admin': 'Indicates whether this user has administrative privileges',
    'password_token': 'The authentication token for password verification',
    'landing_page': 'The default landing page for the user',
    'session_timeout_limit': 'The session timeout duration in minutes',
    'migrate_to_backend': 'The target authentication backend for migration',
    'actor_identifier': 'The identifier for the actor or entity',
    '_data': 'Additional data stored in JSON format',
    'application_api_key': 'The API key for application access',
    'api_key': 'The API key for authentication',
    'config_schema_url': 'The URL for the configuration schema',
    'user_group': 'The group to which the user belongs'
}

# SQL reserved words to check
sql_reserved_words = {
    'select', 'from', 'where', 'join', 'inner', 'left', 'right', 'outer', 'on', 'and', 'or', 'not',
    'in', 'exists', 'between', 'like', 'null', 'true', 'false', 'case', 'when', 'then', 'else',
    'end', 'as', 'distinct', 'all', 'union', 'intersect', 'except', 'order', 'by', 'group',
    'having', 'limit', 'offset', 'insert', 'update', 'delete', 'create', 'drop', 'alter',
    'table', 'view', 'index', 'database', 'schema', 'column', 'constraint', 'primary', 'foreign',
    'key', 'references', 'unique', 'check', 'default', 'auto_increment', 'identity'
}

# Common abbreviations that should be expanded
common_abbreviations = {
    'id': 'identifier',
    'num': 'number',
    'qty': 'quantity',
    'amt': 'amount',
    'desc': 'description',
    'addr': 'address',
    'tel': 'telephone',
    'mgr': 'manager',
    'dept': 'department',
    'org': 'organization',
    'cat': 'category',
    'ref': 'reference',
    'tmp': 'temporary',
    'temp': 'temporary',
    'min': 'minimum',
    'max': 'maximum',
    'avg': 'average',
    'std': 'standard'
}


def check_snake_case_columns(yml_data: Dict[str, Any]) -> List[str]:
    """Check if all column names follow snake_case convention."""
    violations = []
    
    def check_columns_in_section(section: List[Dict], section_name: str):
        for item in section:
            if 'columns' in item:
                for column in item['columns']:
                    col_name = column.get('name', '')
                    if col_name and not re.match(r'^[a-z][a-z0-9_]*$', col_name):
                        violations.append(f"{section_name} '{item.get('name', 'unknown')}' has non-snake_case column: '{col_name}'")
    
    if 'models' in yml_data:
        check_columns_in_section(yml_data['models'], 'Model')
    
    if 'sources' in yml_data:
        for source in yml_data['sources']:
            if 'tables' in source:
                check_columns_in_section(source['tables'], f"Source '{source.get('name', 'unknown')}'")
    
    return violations


def check_reserved_words(yml_data: Dict[str, Any]) -> List[str]:
    """Check for SQL reserved words used as column names."""
    violations = []
    
    def check_columns_in_section(section: List[Dict], section_name: str):
        for item in section:
            if 'columns' in item:
                for column in item['columns']:
                    col_name = column.get('name', '').lower()
                    if col_name in sql_reserved_words:
                        violations.append(f"{section_name} '{item.get('name', 'unknown')}' uses reserved word as column: '{col_name}'")
    
    if 'models' in yml_data:
        check_columns_in_section(yml_data['models'], 'Model')
    
    if 'sources' in yml_data:
        for source in yml_data['sources']:
            if 'tables' in source:
                check_columns_in_section(source['tables'], f"Source '{source.get('name', 'unknown')}'")
    
    return violations


def check_abbreviations(yml_data: Dict[str, Any]) -> List[str]:
    """Check for common abbreviations that should be expanded."""
    violations = []
    
    def check_columns_in_section(section: List[Dict], section_name: str):
        for item in section:
            if 'columns' in item:
                for column in item['columns']:
                    col_name = column.get('name', '').lower()
                    # Split by underscore and check each part
                    parts = col_name.split('_')
                    for part in parts:
                        if part in common_abbreviations and part != 'id':  # 'id' is acceptable
                            suggestion = common_abbreviations[part]
                            violations.append(f"{section_name} '{item.get('name', 'unknown')}' has abbreviation '{part}' in column '{col_name}', consider '{suggestion}'")
    
    if 'models' in yml_data:
        check_columns_in_section(yml_data['models'], 'Model')
    
    if 'sources' in yml_data:
        for source in yml_data['sources']:
            if 'tables' in source:
                check_columns_in_section(source['tables'], f"Source '{source.get('name', 'unknown')}'")
    
    return violations


def check_generic_descriptions(yml_data: Dict[str, Any]) -> List[str]:
    """Check for generic or meaningless descriptions."""
    violations = []
    generic_patterns = [
        r'^the\s+\w+\s+field$',
        r'^field\s+for\s+\w+$',
        r'^data\s+field$',
        r'^column\s+\w+$',
        r'^\w+\s+column$',
        r'^$',  # Empty description
        r'^\s*$',  # Whitespace only
        r'^todo$',
        r'^tbd$',
        r'^to\s+be\s+determined$'
    ]
    
    def check_columns_in_section(section: List[Dict], section_name: str):
        for item in section:
            if 'columns' in item:
                for column in item['columns']:
                    description = column.get('description', '').strip().lower()
                    col_name = column.get('name', 'unknown')
                    
                    if not description:
                        violations.append(f"{section_name} '{item.get('name', 'unknown')}' column '{col_name}' has no description")
                        continue
                    
                    for pattern in generic_patterns:
                        if re.match(pattern, description):
                            violations.append(f"{section_name} '{item.get('name', 'unknown')}' column '{col_name}' has generic description: '{description}'")
                            break
    
    if 'models' in yml_data:
        check_columns_in_section(yml_data['models'], 'Model')
    
    if 'sources' in yml_data:
        for source in yml_data['sources']:
            if 'tables' in source:
                check_columns_in_section(source['tables'], f"Source '{source.get('name', 'unknown')}'")
    
    return violations


def update_predefined_descriptions(yml_data: Dict[str, Any], file_path: str) -> List[str]:
    """Update column descriptions with predefined ones where applicable."""
    updates = []
    
    def update_columns_in_section(section: List[Dict], section_name: str):
        for item in section:
            if 'columns' in item:
                for column in item['columns']:
                    col_name = column.get('name', '').lower()
                    current_description = column.get('description', '').strip()
                    
                    if col_name in predefined_descriptions:
                        new_description = predefined_descriptions[col_name]
                        
                        # Only update if current description is missing or generic
                        should_update = (
                            not current_description or
                            current_description.lower() in ['', 'todo', 'tbd', 'to be determined'] or
                            re.match(r'^the\s+\w+\s+field$', current_description.lower()) or
                            re.match(r'^field\s+for\s+\w+$', current_description.lower())
                        )
                        
                        if should_update:
                            column['description'] = new_description
                            updates.append(f"Updated description for {section_name} '{item.get('name', 'unknown')}' column '{col_name}'")
    
    if 'models' in yml_data:
        update_columns_in_section(yml_data['models'], 'Model')
    
    if 'sources' in yml_data:
        for source in yml_data['sources']:
            if 'tables' in source:
                update_columns_in_section(source['tables'], f"Source '{source.get('name', 'unknown')}'")
    
    return updates


def create_backup(file_path: str) -> str:
    """Create a timestamped backup of the YAML file."""
    backup_path = f"{file_path}.backup_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    
    try:
        with open(file_path, 'r') as original:
            content = original.read()
        
        with open(backup_path, 'w') as backup:
            backup.write(content)
        
        logger.info(f"Created backup: {backup_path}")
        return backup_path
    except Exception as e:
        logger.error(f"Failed to create backup: {e}")
        return ""


def run_quality_checks(yml_path: str, update_descriptions: bool = True, create_backup_file: bool = True) -> List[str]:
    """
    Run comprehensive quality checks on a DBT YAML file.
    
    Args:
        yml_path: Path to the YAML file to check
        update_descriptions: Whether to update predefined descriptions
        create_backup_file: Whether to create backup before modifications
    
    Returns:
        List of violation messages found
    """
    if not os.path.exists(yml_path):
        logger.error(f"YAML file not found: {yml_path}")
        return [f"File not found: {yml_path}"]
    
    try:
        # Load YAML file
        with open(yml_path, 'r') as f:
            yml_data = yaml.safe_load(f)
        
        if not yml_data:
            return [f"Empty or invalid YAML file: {yml_path}"]
        
        all_violations = []
        
        # Run all quality checks
        logger.info(f"Running quality checks on: {yml_path}")
        
        # Check snake_case naming
        snake_case_violations = check_snake_case_columns(yml_data)
        all_violations.extend(snake_case_violations)
        
        # Check reserved words
        reserved_word_violations = check_reserved_words(yml_data)
        all_violations.extend(reserved_word_violations)
        
        # Check abbreviations
        abbreviation_violations = check_abbreviations(yml_data)
        all_violations.extend(abbreviation_violations)
        
        # Check generic descriptions
        generic_desc_violations = check_generic_descriptions(yml_data)
        all_violations.extend(generic_desc_violations)
        
        # Update predefined descriptions if requested
        updates = []
        if update_descriptions:
            # Create backup before modifications
            if create_backup_file and (snake_case_violations or reserved_word_violations or generic_desc_violations):
                create_backup(yml_path)
            
            updates = update_predefined_descriptions(yml_data, yml_path)
            
            # Save updated YAML file
            if updates:
                with open(yml_path, 'w') as f:
                    yaml.dump(yml_data, f, default_flow_style=False, sort_keys=False)
                logger.info(f"Applied {len(updates)} description updates to {yml_path}")
        
        # Report results
        logger.info(f"Quality check completed for {yml_path}:")
        logger.info(f"  - Snake case violations: {len(snake_case_violations)}")
        logger.info(f"  - Reserved word violations: {len(reserved_word_violations)}")
        logger.info(f"  - Abbreviation suggestions: {len(abbreviation_violations)}")
        logger.info(f"  - Generic description issues: {len(generic_desc_violations)}")
        logger.info(f"  - Description updates applied: {len(updates)}")
        
        return all_violations
        
    except Exception as e:
        error_msg = f"Error processing {yml_path}: {e}"
        logger.error(error_msg)
        return [error_msg]


def find_yaml_files(dbt_project_root: str) -> List[str]:
    """Find all YAML files in a DBT project."""
    yaml_files = []
    project_path = Path(dbt_project_root)
    
    if not project_path.exists():
        logger.error(f"DBT project root not found: {dbt_project_root}")
        return []
    
    # Look for YAML files in models directory
    models_dir = project_path / "models"
    if models_dir.exists():
        for yml_file in models_dir.rglob("*.yml"):
            yaml_files.append(str(yml_file))
        for yaml_file in models_dir.rglob("*.yaml"):
            yaml_files.append(str(yaml_file))
    
    logger.info(f"Found {len(yaml_files)} YAML files in {dbt_project_root}")
    return yaml_files


def main():
    """Main entry point for the YAML quality checker."""
    parser = argparse.ArgumentParser(description="DBT YAML Quality Checker")
    parser.add_argument("--yml-path", help="Path to specific YAML file to check")
    parser.add_argument("--dbt-project-root", help="Path to DBT project root (checks all YAML files)")
    parser.add_argument("--update-descriptions", action="store_true", default=True,
                       help="Update predefined column descriptions (default: True)")
    parser.add_argument("--create-backups", action="store_true", default=True,
                       help="Create backup files before modifications (default: True)")
    parser.add_argument("--no-updates", action="store_true",
                       help="Only check for violations, don't make changes")
    
    args = parser.parse_args()
    
    if not args.yml_path and not args.dbt_project_root:
        parser.error("Must provide either --yml-path or --dbt-project-root")
    
    # Disable updates if requested
    if args.no_updates:
        args.update_descriptions = False
        args.create_backups = False
    
    yaml_files = []
    
    if args.yml_path:
        yaml_files = [args.yml_path]
    elif args.dbt_project_root:
        yaml_files = find_yaml_files(args.dbt_project_root)
    
    if not yaml_files:
        logger.error("No YAML files found to process")
        sys.exit(1)
    
    total_violations = 0
    
    for yml_file in yaml_files:
        logger.info(f"\n{'='*60}")
        logger.info(f"Processing: {yml_file}")
        logger.info(f"{'='*60}")
        
        violations = run_quality_checks(
            yml_path=yml_file,
            update_descriptions=args.update_descriptions,
            create_backup_file=args.create_backups
        )
        
        if violations:
            logger.warning(f"Found {len(violations)} violations in {yml_file}:")
            for violation in violations:
                logger.warning(f"  - {violation}")
        else:
            logger.info(f"✅ No violations found in {yml_file}")
        
        total_violations += len(violations)
    
    # Final summary
    logger.info(f"\n{'='*60}")
    logger.info(f"YAML Quality Check Summary")
    logger.info(f"{'='*60}")
    logger.info(f"Files processed: {len(yaml_files)}")
    logger.info(f"Total violations: {total_violations}")
    
    if total_violations > 0:
        logger.warning(f"❌ Found {total_violations} violations across {len(yaml_files)} files")
        sys.exit(1)
    else:
        logger.info(f"✅ All {len(yaml_files)} files passed quality checks")
        sys.exit(0)


if __name__ == "__main__":
    main()