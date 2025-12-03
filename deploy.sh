#!/bin/bash
set -e  # Exit on any error

# Production Deployment Script for P&L Tracker
# Deploys backend to Digital Ocean server at 134.199.211.155

SERVER="root@134.199.211.155"
DEPLOY_PATH="/opt/pnl_tracker"
BACKUP_PATH="/opt/pnl_tracker_backups"
REDIS_PASSWORD="dexscreener_732d9e7d7d74573e0040d736e94e3a29"
TIMESTAMP=$(date +"%Y%m%d_%H%M%S")

echo "🚀 Starting deployment to production..."
echo "📅 Timestamp: $TIMESTAMP"
echo ""

# Step 1: Create backup of current codebase
echo "💾 Step 1/7: Creating backup of current codebase..."
ssh $SERVER "mkdir -p $BACKUP_PATH && \
  cd $DEPLOY_PATH && \
  tar -czf $BACKUP_PATH/backup_$TIMESTAMP.tar.gz \
    --exclude='target' \
    --exclude='.git' \
    --exclude='*.log' \
    . && \
  ls -lh $BACKUP_PATH/backup_$TIMESTAMP.tar.gz"
echo "✅ Backup created: $BACKUP_PATH/backup_$TIMESTAMP.tar.gz"
echo ""

# Step 2: Stop the service
echo "📦 Step 2/7: Stopping pnl-tracker service..."
ssh $SERVER "systemctl stop pnl-tracker"
echo "✅ Service stopped"
echo ""

# Step 3: Transfer project files
echo "📤 Step 3/7: Transferring project files..."
echo "   (excluding target/ and .git/)"
tar -czf - --exclude='target' --exclude='.git' . | ssh $SERVER "cd $DEPLOY_PATH && tar -xzf -"
echo "✅ Files transferred"
echo ""

# Step 4: Build release version
echo "🔨 Step 4/7: Building release binary..."
ssh $SERVER "source ~/.cargo/env && cd $DEPLOY_PATH && cargo build --release"
echo "✅ Release build completed"
echo ""

# Step 5: Build API server specifically
echo "🔨 Step 5/7: Building API server..."
ssh $SERVER "source ~/.cargo/env && cd $DEPLOY_PATH && cargo build -p api_server --release"
echo "✅ API server built"
echo ""

# Step 6: Update Redis configuration
echo "⚙️  Step 6/7: Updating Redis configuration..."
ssh $SERVER "sed -i 's|url = \"redis://localhost:6379\"|url = \"redis://:${REDIS_PASSWORD}@localhost:6379\"|' $DEPLOY_PATH/config.toml"
echo "✅ Redis config updated"
echo ""

# Step 7: Restart the service
echo "🔄 Step 7/7: Restarting pnl-tracker service..."
ssh $SERVER "systemctl stop pnl-tracker && systemctl start pnl-tracker"
echo "✅ Service restarted"
echo ""

# Verify deployment
echo "🔍 Verifying deployment..."
sleep 3
ssh $SERVER "systemctl status pnl-tracker --no-pager -l" || true
echo ""

echo "✅ Deployment complete!"
echo ""
echo "💾 Backup Information:"
echo "   Location: $BACKUP_PATH/backup_$TIMESTAMP.tar.gz"
echo "   To rollback: ./rollback.sh $TIMESTAMP"
echo ""
echo "📊 Next steps:"
echo "   1. Check service status: ssh $SERVER 'systemctl status pnl-tracker'"
echo "   2. View logs: ssh $SERVER 'journalctl -u pnl-tracker -f'"
echo "   3. Test API: curl http://134.199.211.155:8080/health"
echo ""
echo "📋 List all backups: ssh $SERVER 'ls -lh $BACKUP_PATH'"
