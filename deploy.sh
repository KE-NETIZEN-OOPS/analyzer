#!/bin/bash
set -e  # Exit on any error

# Production Deployment Script for P&L Tracker
# Deploys backend to Digital Ocean server at 134.199.211.155

SERVER="root@134.199.211.155"
DEPLOY_PATH="/opt/pnl_tracker"
REDIS_PASSWORD="dexscreener_732d9e7d7d74573e0040d736e94e3a29"

echo "🚀 Starting deployment to production..."
echo ""

# Step 1: Stop the service
echo "📦 Step 1/6: Stopping pnl-tracker service..."
ssh $SERVER "systemctl stop pnl-tracker"
echo "✅ Service stopped"
echo ""

# Step 2: Transfer project files
echo "📤 Step 2/6: Transferring project files..."
echo "   (excluding target/ and .git/)"
tar -czf - --exclude='target' --exclude='.git' . | ssh $SERVER "cd $DEPLOY_PATH && tar -xzf -"
echo "✅ Files transferred"
echo ""

# Step 3: Build release version
echo "🔨 Step 3/6: Building release binary..."
ssh $SERVER "source ~/.cargo/env && cd $DEPLOY_PATH && cargo build --release"
echo "✅ Release build completed"
echo ""

# Step 4: Build API server specifically
echo "🔨 Step 4/6: Building API server..."
ssh $SERVER "source ~/.cargo/env && cd $DEPLOY_PATH && cargo build -p api_server --release"
echo "✅ API server built"
echo ""

# Step 5: Update Redis configuration
echo "⚙️  Step 5/6: Updating Redis configuration..."
ssh $SERVER "sed -i 's|url = \"redis://localhost:6379\"|url = \"redis://:${REDIS_PASSWORD}@localhost:6379\"|' $DEPLOY_PATH/config.toml"
echo "✅ Redis config updated"
echo ""

# Step 6: Restart the service
echo "🔄 Step 6/6: Restarting pnl-tracker service..."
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
echo "📊 Next steps:"
echo "   1. Check service status: ssh $SERVER 'systemctl status pnl-tracker'"
echo "   2. View logs: ssh $SERVER 'journalctl -u pnl-tracker -f'"
echo "   3. Test API: curl http://134.199.211.155:8080/health"
