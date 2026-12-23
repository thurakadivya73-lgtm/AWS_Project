# StyleLane Inventory Management Cloud Application

A cloud-ready, multi-store retail inventory management web application built with **Python & Flask**, **Boto3**, **Amazon DynamoDB**, **Amazon SNS**, **Amazon EC2**, and **AWS IAM Roles & Instance Profiles** — pre-seeded with a realistic **Zara US** flagship apparel dataset.

---

## 1. Problem Statement

Traditional retail inventory management systems suffer from delayed restock alerts, poor visibility into multi-store product levels, and insecure role administration. Store managers frequently struggle to track shipments and maintain continuous shelf availability without automated notification channels.

**StyleLane** solves this by centralizing role-based operations across **Customers, Store Managers, Vendors, and Administrators**, automating stock and shipment notifications via **Amazon SNS**, persisting records in **Amazon DynamoDB**, and authenticating securely through **AWS IAM instance profiles** with zero hardcoded credentials.

---

## 2. Key Features

- **Customer Catalog (`/customer`):** Browse live multi-store Zara US apparel availability by store, category, price, or SKU; inspect cross-store stock inside the product modal; reserve items for store pickup (automatically decrements store inventory and triggers SNS low-stock alerts if thresholds are crossed).
- **Store Manager Dashboard (`/manager`):** Full SKU CRUD (Create, Edit, Delete), quick `+/-` stock adjustments with live SNS threshold alerts, incoming shipment tracking, one-click delivery confirmation (auto-increments inventory), restock request creation, and alert acknowledgment.
- **Vendor Portal (`/vendor`):** Manage incoming restock queues, approve requests, assign carriers & tracking numbers, update ETAs, create proactive dispatches, and trigger automated SNS dispatch/delivery notifications.
- **Administrator Control Panel (`/admin`):** Global KPIs and valuation, multi-store stock health stacked bar chart, category distribution chart, shipment pipeline summary, RBAC user directory CRUD, full SNS audit log with test broadcast trigger, CSV inventory export, and AWS runtime status inspector.
- **Dual Execution Modes:**
  - **AWS Mode:** Persistent Amazon DynamoDB tables + live Amazon SNS notifications via Boto3's default credential chain (IAM Role / EC2 Instance Profile).
  - **Local Demo Mode:** Runs out of the box with zero AWS credentials, storing all mutations persistently in `instance/demo_data.json` and simulating SNS notifications with logged message IDs.

---

## App Live URL 
https://aws-project-three.vercel.app/

## 📸 Application Screenshots

### StyleLane Inventory Management Cloud Application

#### Screenshot 1
<img src="./images/Screenshot%20(11).png" alt="StyleLane Application Screenshot 1" width="100%">

#### Screenshot 2
<img src="./images/Screenshot%20(8).png" alt="StyleLane Application Screenshot 2" width="100%">

#### Screenshot 3
<img src="./images/Screenshot%20(9).png" alt="StyleLane Application Screenshot 3" width="100%">

---


## 3. Technology Stack

| Layer | Technology |
| --- | --- |
| Backend | Python 3.12, Flask 3.1, Gunicorn 23 |
| AWS SDK | Boto3 1.35 / Botocore |
| Frontend | HTML5, CSS3, Vanilla JavaScript (Responsive) |
| Database | Amazon DynamoDB (AWS) / `instance/demo_data.json` (Local Demo) |
| Notifications | Amazon SNS (AWS) / Simulated Event Log (Local Demo) |
| Hosting | Amazon EC2 (Linux) |
| Security / IAM | AWS IAM Roles & EC2 Instance Profiles (least privilege) |

---

## 4. Project Structure

```text
Stylelane-inventory-cloud/
├── app.py                   # Single-file Flask backend, Boto3 DynamoDB/SNS, Local JSON store, REST APIs
├── requirements.txt         # Python dependencies
├── README.md                # Architecture, setup, IAM policy, DynamoDB & EC2 deployment guide
├── .gitignore
├── templates/
│   ├── base.html            # Shared mode bar, responsive navbar, footer & toast container
│   ├── index.html           # Editorial landing page & role launchers
│   ├── login.html           # Role sign-in, customer signup & local demo switcher
│   ├── customer.html        # Customer catalog, multi-store lookup & pickup reservations
│   ├── manager.html         # Store manager inventory CRUD, shipments & SNS alerts
│   ├── vendor.html          # Vendor restock queue, dispatch & tracking updates
│   └── admin.html           # Admin analytics, RBAC users, SNS audit log & AWS config
├── static/
│   ├── css/
│   │   └── style.css        # Responsive luxury-retail design system
│   ├── js/
│   │   └── script.js        # Shared fetch API client, badges, modals, tabs & toasts
│   └── images/
│       ├── hero-boutique.jpg
│       ├── cat-women.jpg
│       ├── cat-men.jpg
│       └── cat-accessories.jpg
└── instance/
    └── demo_data.json       # Auto-generated persistent local Zara US demo dataset
```

---

## 5. Application Architecture

```text
[ Browser: Customer / Manager / Vendor / Admin ]
                      │ HTTPS / HTTP
                      ▼
       [ Amazon EC2 (Gunicorn + Flask app.py) ]
          │                                 │
          │ IAM Instance Profile (no keys)  │
          ▼                                 ▼
  [ Amazon DynamoDB ]                [ Amazon SNS Topic ]
  • stylelane_users                  • LOW_STOCK / OUT_OF_STOCK
  • stylelane_inventory              • SHIPMENT_REQUESTED
  • stylelane_shipments              • SHIPMENT_DISPATCHED
  • stylelane_alerts                 • SHIPMENT_DELIVERED
  • stylelane_orders                 • ORDER_PLACED / SYSTEM_TEST
                                            │
                                            ▼
                              [ Email / SMS / SQS Subscribers ]
```

---

## 6. DynamoDB Table Design

| Table Name (Env Var) | Partition Key | Sort Key | Purpose & Key Attributes |
| --- | --- | --- | --- |
| `stylelane_users` (`TABLE_USERS`) | `user_id` (S) | — | Users & RBAC roles (`email`, `name`, `password_hash`, `role`, `store_id`, `company`, `status`) |
| `stylelane_inventory` (`TABLE_INVENTORY`) | `store_id` (S) | `sku` (S) | Multi-store Zara US apparel (`product_name`, `category`, `quantity`, `reorder_threshold`, `unit_price`, `vendor_id`) |
| `stylelane_shipments` (`TABLE_SHIPMENTS`) | `store_id` (S) | `shipment_id` (S) | Restock orders & tracking (`sku`, `quantity`, `status`, `carrier`, `tracking_number`, `expected_date`) |
| `stylelane_alerts` (`TABLE_ALERTS`) | `alert_id` (S) | `created_at` (S) | SNS event & audit logs (`event_type`, `severity`, `channel`, `sns_message_id`, `status`, `acknowledged`) |
| `stylelane_orders` (`TABLE_ORDERS`) | `user_id` (S) | `order_id` (S) | Customer pickup reservations (`store_id`, `sku`, `size`, `quantity`, `total_amount`, `status`) |

### AWS CLI Table Creation Commands

```bash
export AWS_REGION=us-east-1

aws dynamodb create-table --region $AWS_REGION \
  --table-name stylelane_users \
  --attribute-definitions AttributeName=user_id,AttributeType=S \
  --key-schema AttributeName=user_id,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION \
  --table-name stylelane_inventory \
  --attribute-definitions AttributeName=store_id,AttributeType=S AttributeName=sku,AttributeType=S \
  --key-schema AttributeName=store_id,KeyType=HASH AttributeName=sku,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION \
  --table-name stylelane_shipments \
  --attribute-definitions AttributeName=store_id,AttributeType=S AttributeName=shipment_id,AttributeType=S \
  --key-schema AttributeName=store_id,KeyType=HASH AttributeName=shipment_id,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION \
  --table-name stylelane_alerts \
  --attribute-definitions AttributeName=alert_id,AttributeType=S AttributeName=created_at,AttributeType=S \
  --key-schema AttributeName=alert_id,KeyType=HASH AttributeName=created_at,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION \
  --table-name stylelane_orders \
  --attribute-definitions AttributeName=user_id,AttributeType=S AttributeName=order_id,AttributeType=S \
  --key-schema AttributeName=user_id,KeyType=HASH AttributeName=order_id,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST
```

---

## 7. Amazon SNS Topic Configuration

```bash
# 1. Create the SNS topic
aws sns create-topic --name stylelane-inventory-alerts --region us-east-1

# 2. Subscribe store manager / operations email (confirm via email inbox)
aws sns subscribe \
  --topic-arn arn:aws:sns:us-east-1:<ACCOUNT_ID>:stylelane-inventory-alerts \
  --protocol email \
  --notification-endpoint ops-alerts@example.com \
  --region us-east-1
```

Set the resulting ARN in the non-secret `SNS_TOPIC_ARN` environment variable on EC2.

---

## 8. Least-Privilege AWS IAM Role & Policy

Create an IAM Role for **EC2** (e.g., `StyleLaneEC2AppRole`) and attach it as the EC2 Instance Profile. Attach this inline least-privilege policy (replace `<REGION>` and `<ACCOUNT_ID>`):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "StyleLaneDynamoDBAccess",
      "Effect": "Allow",
      "Action": [
        "dynamodb:DescribeTable",
        "dynamodb:GetItem",
        "dynamodb:PutItem",
        "dynamodb:UpdateItem",
        "dynamodb:DeleteItem",
        "dynamodb:Query",
        "dynamodb:Scan"
      ],
      "Resource": [
        "arn:aws:dynamodb:<REGION>:<ACCOUNT_ID>:table/stylelane_users",
        "arn:aws:dynamodb:<REGION>:<ACCOUNT_ID>:table/stylelane_inventory",
        "arn:aws:dynamodb:<REGION>:<ACCOUNT_ID>:table/stylelane_shipments",
        "arn:aws:dynamodb:<REGION>:<ACCOUNT_ID>:table/stylelane_alerts",
        "arn:aws:dynamodb:<REGION>:<ACCOUNT_ID>:table/stylelane_orders"
      ]
    },
    {
      "Sid": "StyleLaneSNSPublish",
      "Effect": "Allow",
      "Action": [
        "sns:Publish"
      ],
      "Resource": "arn:aws:sns:<REGION>:<ACCOUNT_ID>:stylelane-inventory-alerts"
    }
  ]
}
```

> **Security Note:** Never store `AWS_ACCESS_KEY_ID` or `AWS_SECRET_ACCESS_KEY` in code, `.env` files, or frontend assets. `app.py` exclusively uses Boto3's default credential provider chain.

---

## 9. Environment Variable Configuration (Non-Secret)

| Variable | Default | Description |
| --- | --- | --- |
| `APP_MODE` | `auto` | `auto` (detect AWS or fall back to local), `local`, or `aws` |
| `AWS_REGION` | `us-east-1` | AWS region for DynamoDB & SNS |
| `TABLE_USERS` | `stylelane_users` | DynamoDB users table name |
| `TABLE_INVENTORY` | `stylelane_inventory` | DynamoDB inventory table name |
| `TABLE_SHIPMENTS` | `stylelane_shipments` | DynamoDB shipments table name |
| `TABLE_ALERTS` | `stylelane_alerts` | DynamoDB alerts table name |
| `TABLE_ORDERS` | `stylelane_orders` | DynamoDB customer orders table name |
| `SNS_TOPIC_ARN` | `""` | Target SNS topic ARN for live alerts |
| `ALLOW_DEMO_SWITCH` | `true` | Allows 1-click role switching in Local Demo Mode only |
| `FLASK_SECRET_KEY` | generated | Session signing key (set explicitly in production) |
| `HOST` / `PORT` | `127.0.0.1` / `5000` | Server bind host and port |

---

## 10. Local Installation & Execution

### Windows (PowerShell)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python app.py
```

### Linux / macOS

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python app.py
```

Open **http://127.0.0.1:5000** in your browser.

### Default Local Demo Accounts

| Role | Email | Password |
| --- | --- | --- |
| Administrator | `admin@stylelane.io` | `Admin@123` |
| Store Manager (SoHo) | `manager.soho@stylelane.io` | `Manager@123` |
| Store Manager (Beverly Hills) | `manager.bevh@stylelane.io` | `Manager@123` |
| Vendor (Inditex Supply US) | `vendor.inditex@stylelane.io` | `Vendor@123` |
| Customer | `olivia.hayes@example.com` | `Customer@123` |

---

## 11. Amazon EC2 Deployment Steps

1. **Launch EC2 Instance:** Amazon Linux 2023 or Ubuntu 22.04 (`t3.small` or `t3.micro`).
2. **Attach IAM Instance Profile:** Assign `StyleLaneEC2AppRole` (see Section 8).
3. **Security Group:** Allow inbound TCP `22` (SSH from your IP), `80` (HTTP), and `443` (HTTPS).
4. **Install Python & Clone Project:**
   ```bash
   sudo dnf update -y && sudo dnf install -y python3 python3-pip git
   git clone <YOUR_REPO_URL> stylelane && cd stylelane
   python3 -m venv .venv && source .venv/bin/activate
   pip install -r requirements.txt
   ```
5. **Configure Non-Secret Environment Variables:**
   ```bash
   export APP_MODE=aws
   export AWS_REGION=us-east-1
   export SNS_TOPIC_ARN="arn:aws:sns:us-east-1:<ACCOUNT_ID>:stylelane-inventory-alerts"
   export FLASK_SECRET_KEY="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
   export ALLOW_DEMO_SWITCH=false
   ```
6. **Optional — Seed DynamoDB Tables from Local Demo Seed:**
   Run once using your IAM-equipped EC2 instance to populate initial Zara US items:
   ```bash
   python3 -c "import app; s=app.build_seed_data(); [app.cloud.save_user(u) for u in s['users']]; [app.cloud.save_inventory_item(i) for i in s['inventory']]; [app.cloud.save_shipment(x) for x in s['shipments']]; [app.cloud.save_order(o) for o in s['orders']]; [app.cloud.save_alert(a) for a in s['alerts']]; print('Seeded DynamoDB successfully')"
   ```
7. **Run with Gunicorn (behind Nginx in production):**
   ```bash
   gunicorn -w 2 -b 0.0.0.0:5000 app:app
   ```

---

## 12. Testing Instructions

1. **Health & Mode Check:** `GET http://127.0.0.1:5000/api/health`
2. **Role Auth & RBAC:** Confirm unauthenticated requests to `/api/admin/overview` return `401`, and customer access to `/api/inventory` POST returns `403`.
3. **End-to-End Low-Stock SNS Flow:**
   - Sign in as **Store Manager**, decrement a SKU until `quantity <= reorder_threshold`.
   - Verify a `LOW_STOCK` or `OUT_OF_STOCK` alert appears immediately under the **SNS Alert Feed** tab.
4. **End-to-End Restock Delivery Flow:**
   - Manager creates a restock request → Vendor updates to `Dispatched` with tracking → Manager clicks **Confirm Delivery**.
   - Verify inventory count automatically increases and a `SHIPMENT_DELIVERED` SNS alert is logged.
5. **Customer Reservation Flow:**
   - Sign in as **Customer**, reserve an item from `/customer`, confirm stock decreases and order appears in **My Pickup Reservations**.
6. **Persistence Check:** Stop and restart `python app.py`; confirm updated stock counts, shipments, orders, and alerts remain intact in `instance/demo_data.json`.

> **Note on AWS Verification:** Automated local tests run in **Local Demo Mode** (`instance/demo_data.json` + simulated SNS). Live DynamoDB and SNS execution requires provisioning the tables, topic, and EC2 IAM instance profile in your AWS account.
