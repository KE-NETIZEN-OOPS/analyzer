#!/bin/bash
set -e  # Exit on any error

# Rollback Script for P&L Tracker
# Restores a previous backup from timestamped archive

SERVER="root@134.199.211.155"
DEPLOY_PATH="/opt/pnl_tracker"
BACKUP_PATH="/opt/pnl_tracker_backups"
REDIS_PASSWORD="dexscreener_732d9e7d7d74573e0040d736e94e3a29"

# Check if timestamp argument is provided
if [ -z "$1" ]; then
    echo "❌ Error: Timestamp required"
    echo ""
    echo "Usage: ./rollback.sh <timestamp>"
    echo ""
    echo "Available backups:"
    ssh $SERVER "ls -lh $BACKUP_PATH"
    echo ""
    echo "Example: ./rollback.sh 20251203_120000"
    exit 1
fi

TIMESTAMP=$1
BACKUP_FILE="$BACKUP_PATH/backup_$TIMESTAMP.tar.gz"

echo "🔄 Starting rollback to backup: $TIMESTAMP"
echo ""

# Step 1: Verify backup exists
echo "🔍 Step 1/6: Verifying backup exists..."
ssh $SERVER "if [ ! -f $BACKUP_FILE ]; then echo 'Backup file not found: $BACKUP_FILE'; exit 1; fi"
ssh $SERVER "ls -lh $BACKUP_FILE"
echo "✅ Backup verified"
echo ""

# Step 2: Create backup of current state (before rollback)
ROLLBACK_TIMESTAMP=$(date +"%Y%m%d_%H%M%S")
echo "💾 Step 2/6: Creating backup of current state before rollback..."
ssh $SERVER "cd $DEPLOY_PATH && \
  tar -czf $BACKUP_PATH/pre_rollback_$ROLLBACK_TIMESTAMP.tar.gz \
    --exclude='target' \
    --exclude='.git' \
    --exclude='*.log' \
    ."
echo "✅ Current state backed up: pre_rollback_$ROLLBACK_TIMESTAMP.tar.gz"
echo ""

# Step 3: Stop the service
echo "📦 Step 3/6: Stopping pnl-tracker service..."
ssh $SERVER "systemctl stop pnl-tracker"
echo "✅ Service stopped"
echo ""

# Step 4: Restore backup
echo "📥 Step 4/6: Restoring backup..."
ssh $SERVER "cd $DEPLOY_PATH && rm -rf * && tar -xzf $BACKUP_FILE"
echo "✅ Backup restored"
echo ""

# Step 5: Rebuild (using cached dependencies from restored Cargo.lock)
echo "🔨 Step 5/6: Rebuilding from restored code..."
ssh $SERVER "source ~/.cargo/env && cd $DEPLOY_PATH && cargo build -p api_server --release"
echo "✅ Rebuild completed"
echo ""

# Step 6: Update Redis config and restart
echo "🔄 Step 6/6: Updating config and restarting service..."
ssh $SERVER "sed -i 's|url = \"redis://localhost:6379\"|url = \"redis://:${REDIS_PASSWORD}@localhost:6379\"|' $DEPLOY_PATH/config.toml"
ssh $SERVER "systemctl start pnl-tracker"
echo "✅ Service restarted"
echo ""

# Verify rollback
echo "🔍 Verifying rollback..."
sleep 3
ssh $SERVER "systemctl status pnl-tracker --no-pager -l" || true
echo ""

echo "✅ Rollback complete!"
echo ""
echo "📊 Rollback Summary:"
echo "   Restored from: $BACKUP_FILE"
echo "   Pre-rollback backup: $BACKUP_PATH/pre_rollback_$ROLLBACK_TIMESTAMP.tar.gz"
echo ""
echo "📋 Next steps:"
echo "   1. Test API: curl http://134.199.211.155:8080/health"
echo "   2. View logs: ssh $SERVER 'journalctl -u pnl-tracker -f'"
echo "   3. If rollback failed, restore pre-rollback: ./rollback.sh ${ROLLBACK_TIMESTAMP#pre_rollback_}"
