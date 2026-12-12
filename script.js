/**
 * ==============================================================================
 * CRUSHER PLANT SPARE PARTS INVENTORY MANAGEMENT SYSTEM
 * File: script.js
 * 
 * Beginner-Friendly Architecture:
 * 1. Storage Keys & Demo Data (Crusher & Truck Spare Parts)
 * 2. State Management (LocalStorage read & write)
 * 3. App Initialization & Tab Navigation
 * 4. Dashboard KPIs & Metrics
 * 5. Inventory Table, Search & Filter Functions
 * 6. Product Creation & Management
 * 7. Barcode Scanner Terminal & USB Scanner Support
 * 8. Issue Spare Parts (Vehicle/Equipment Repair)
 * 9. Return Spare Parts (Restocking Unused Parts)
 * 10. Transaction History Logging
 * 11. Amazon SNS Notification Architecture & Mock Dispatcher
 * 12. Audio Beep & Toast Notification Utilities
 * ==============================================================================
 */

// ==============================================================================
// 1. STORAGE KEYS & REALISTIC DEMO DATA
// ==============================================================================
const STORAGE_KEYS = {
    PRODUCTS: "rockcrush_inventory_products",
    TRANSACTIONS: "rockcrush_inventory_transactions",
    SNS_QUEUE: "rockcrush_sns_notifications_queue",
    DEMO_CLEANED: "rockcrush_demo_cleaned_v1"
};

// Exact barcodes & transaction IDs originally seeded as Antigravity demo data
const DEMO_PRODUCT_BARCODES = [
    "CRUSH-JAW-01",
    "CRUSH-CONE-02",
    "TRK-TYR-101",
    "TRK-BRK-77",
    "TRK-SPG-14",
    "CONV-ROL-55",
    "HYD-FLT-09",
    "BLT-V-315",
    "SCR-MSH-20",
    "LUB-GRS-02"
];

const DEMO_TRANSACTION_IDS = [
    "TXN-1000",
    "TXN-1001",
    "TXN-1002",
    "TXN-1003"
];

// No automatic dummy/demo products or transactions are seeded
const INITIAL_PRODUCTS = [];
const INITIAL_TRANSACTIONS = [];

// ==============================================================================
// 2. STATE MANAGEMENT (LOCALSTORAGE HELPERS)
// ==============================================================================

/**
 * One-time cleanup that removes only the 10 original Antigravity demo products
 * and 4 demo transactions from localStorage while keeping all user-added items.
 */
function removeOriginalDemoDataOnce() {
    if (localStorage.getItem(STORAGE_KEYS.DEMO_CLEANED) === "true") {
        return;
    }

    const rawProducts = localStorage.getItem(STORAGE_KEYS.PRODUCTS);
    if (rawProducts) {
        try {
            const parsedProducts = JSON.parse(rawProducts);
            if (Array.isArray(parsedProducts)) {
                const cleanedProducts = parsedProducts.filter(
                    p => !DEMO_PRODUCT_BARCODES.includes(String(p.barcode || "").toUpperCase())
                );
                localStorage.setItem(STORAGE_KEYS.PRODUCTS, JSON.stringify(cleanedProducts));
            }
        } catch (err) {
            console.error("Error cleaning demo products from localStorage", err);
        }
    }

    const rawTxns = localStorage.getItem(STORAGE_KEYS.TRANSACTIONS);
    if (rawTxns) {
        try {
            const parsedTxns = JSON.parse(rawTxns);
            if (Array.isArray(parsedTxns)) {
                const cleanedTxns = parsedTxns.filter(
                    t => !DEMO_TRANSACTION_IDS.includes(String(t.id || ""))
                );
                localStorage.setItem(STORAGE_KEYS.TRANSACTIONS, JSON.stringify(cleanedTxns));
            }
        } catch (err) {
            console.error("Error cleaning demo transactions from localStorage", err);
        }
    }

    localStorage.setItem(STORAGE_KEYS.DEMO_CLEANED, "true");
}

/**
 * Gets all products from browser LocalStorage.
 * Returns an empty array if none exist (does not seed dummy products).
 */
function getProducts() {
    const data = localStorage.getItem(STORAGE_KEYS.PRODUCTS);
    if (!data) {
        return [];
    }
    try {
        return JSON.parse(data);
    } catch (err) {
        console.error("Error parsing products from localStorage", err);
        return [];
    }
}

/**
 * Saves updated product list to LocalStorage.
 */
function saveProducts(products) {
    localStorage.setItem(STORAGE_KEYS.PRODUCTS, JSON.stringify(products));
}

// ==============================================================================
// AWS DYNAMODB CONNECTION - LOAD INVENTORY
// ==============================================================================

const AWS_GET_PRODUCTS_URL =
    "https://44glwkead8.execute-api.us-west-1.amazonaws.com/dev/api/get/allproducts";

async function loadProductsFromAWS() {
    try {
        console.log("Loading inventory from AWS DynamoDB...");

        const response = await fetch(AWS_GET_PRODUCTS_URL);

        if (!response.ok) {
            throw new Error("AWS GET API failed. Status: " + response.status);
        }

        const data = await response.json();

        // Convert AWS product format into the format used by this website
        const awsProducts = data.products.map(product => ({
            id: product.productId,
            barcode: product.productId,
            name: product.partName,
            category: product.category,
            quantity: Number(product.availableQty),
            minStock: Number(product.minRequired)
        }));

        // Replace locally cached products with the AWS inventory
        saveProducts(awsProducts);

        console.log("AWS inventory loaded successfully:", awsProducts);

        return true;

    } catch (error) {
        console.error("AWS Inventory Loading Error:", error);

        showToast(
            "Could not load inventory from AWS. Please check your connection.",
            "danger"
        );

        return false;
    }
}

/**
 * Gets transaction history from LocalStorage.
 * Returns an empty array if none exist (does not seed dummy transactions).
 */
function getTransactions() {
    const data = localStorage.getItem(STORAGE_KEYS.TRANSACTIONS);
    if (!data) {
        return [];
    }
    try {
        return JSON.parse(data);
    } catch (err) {
        console.error("Error parsing transactions", err);
        return [];
    }
}

/**
 * Records a new transaction into LocalStorage.
 */
function recordTransaction(transaction) {
    const transactions = getTransactions();
    transactions.unshift(transaction); // add to top of list
    localStorage.setItem(STORAGE_KEYS.TRANSACTIONS, JSON.stringify(transactions));
}

// ==============================================================================
// 3. AMAZON SNS (SIMPLE NOTIFICATION SERVICE) ARCHITECTURE
// ==============================================================================
/**
 * FUTURE AWS INTEGRATION EXPLANATION:
 * When you are ready to connect Amazon SNS, you can replace the internal queue 
 * with the AWS SDK for JavaScript v3 (snsClient.send(new PublishCommand(...))) 
 * or an AWS API Gateway endpoint connected to an AWS Lambda function.
 */
const AmazonSNS = {
    // Configuration placeholders for future AWS connection
    config: {
        region: "us-east-1",
        topicArn: "arn:aws:sns:us-east-1:123456789012:CrusherPlant-LowStockAlerts",
        managerEmail: "manager.plant@crusheroperations.com",
        isLiveAwsConnected: false // Set to true once AWS credentials are configured
    },

    /**
     * Dispatches a Low Stock notification payload.
     * Currently saves to a simulated SNS outbox log in localStorage.
     */
    publishLowStockAlert: function (product) {
        const payload = {
            TopicArn: this.config.topicArn,
            Subject: `[CRITICAL ALERT] Low Stock: ${product.name} (${product.barcode})`,
            Message:
                `*** CRUSHER PLANT AUTOMATED INVENTORY ALERT ***
Timestamp: ${new Date().toLocaleString()}
Alert: Spare part quantity has dropped at or below critical minimum threshold.

Product Name: ${product.name}
Barcode ID:   ${product.barcode}
Category:     ${product.category}
Current Available Units: ${product.quantity}
Minimum Stock Threshold: ${product.minStock}

Immediate Action: Please generate purchase requisition for replenishment.
Dispatcher: Amazon SNS Automation Service`,
            Timestamp: new Date().toISOString()
        };

        // If live AWS SNS client is connected in future, execute AWS SDK here:
        // await snsClient.send(new PublishCommand(payload));

        // For now, save to local simulated SNS dispatch queue:
        const queue = AmazonSNS.getQueue();
        queue.unshift(payload);
        localStorage.setItem(STORAGE_KEYS.SNS_QUEUE, JSON.stringify(queue));

        // Re-render SNS log queue on screen
        AmazonSNS.renderQueue();

        console.log("%c[Amazon SNS Dispatch] Notification Published:", "color: #ff9900; font-weight: bold;", payload);
    },

    getQueue: function () {
        const data = localStorage.getItem(STORAGE_KEYS.SNS_QUEUE);
        if (!data) return [];
        try {
            return JSON.parse(data);
        } catch (e) {
            return [];
        }
    },

    renderQueue: function () {
        const queue = AmazonSNS.getQueue();
        const container = document.getElementById("snsDispatchQueue");
        if (!container) return;

        if (queue.length === 0) {
            container.innerHTML = `<div class="empty-state-text">No SNS notifications dispatched yet. When stock falls below minimum, events will appear here.</div>`;
            return;
        }

        container.innerHTML = queue.map(entry => `
            <div class="sns-log-entry">
                <div class="sns-log-header">
                    <span>Topic: ${entry.TopicArn.split(":").pop()}</span>
                    <span>${new Date(entry.Timestamp).toLocaleTimeString()}</span>
                </div>
                <div class="sns-log-subject">${escapeHtml(entry.Subject)}</div>
                <div class="sns-log-body">${escapeHtml(entry.Message)}</div>
            </div>
        `).join("");
    }
};

// ==============================================================================
// 4. TAB NAVIGATION & INITIALIZATION
// ==============================================================================
document.addEventListener("DOMContentLoaded", async () => {
    // 1. Initialize clock
    updateClock();
    setInterval(updateClock, 1000);

    // 2. Setup navigation tabs
    setupTabNavigation();

    // 3. Setup modals & event listeners
    setupModals();
    setupProductForm();
    setupBarcodeScanner();
    setupIssuePartForm();
    setupReturnPartForm();
    setupInventoryFilters();
    setupTransactionFilters();
    setupGlobalActionListeners();

    // 4. Remove original demo items once, then load & render all screens
    // 4. Remove original demo items once
    removeOriginalDemoDataOnce();

    // 5. Load the latest inventory from AWS DynamoDB
    await loadProductsFromAWS();

    // 6. Render all website screens
    refreshAllViews();
    AmazonSNS.renderQueue();

    // 5. Button to simulate SNS alert test
    const testSnsBtn = document.getElementById("btnTestSnsAlert");
    if (testSnsBtn) {
        testSnsBtn.addEventListener("click", () => {
            const demoProd = {
                name: "Jaw Crusher Fixed Jaw Plate (Mn18Cr2)",
                barcode: "CRUSH-JAW-01",
                category: "Crusher Machinery",
                quantity: 1,
                minStock: 2
            };
            AmazonSNS.publishLowStockAlert(demoProd);
            showToast("Test Amazon SNS email alert payload dispatched!", "success");
            playSuccessBeep();
        });
    }

    // 6. Reset Local Data Button (clears localStorage without adding dummy data)
    const resetBtn = document.getElementById("btnResetDemo");
    if (resetBtn) {
        resetBtn.addEventListener("click", () => {
            if (confirm("Clear all locally cached inventory, transactions, and SNS logs?")) {
                localStorage.removeItem(STORAGE_KEYS.PRODUCTS);
                localStorage.removeItem(STORAGE_KEYS.TRANSACTIONS);
                localStorage.removeItem(STORAGE_KEYS.SNS_QUEUE);
                refreshAllViews();
                AmazonSNS.renderQueue();
                showToast("Local cache cleared.", "info");
            }
        });
    }
});

/**
 * Updates the current date and time in the top header.
 */
function updateClock() {
    const el = document.getElementById("currentDateTime");
    if (el) {
        const now = new Date();
        el.innerText = now.toLocaleString("en-US", {
            weekday: "short",
            month: "short",
            day: "numeric",
            hour: "2-digit",
            minute: "2-digit",
            second: "2-digit"
        });
    }
}

/**
 * Handles sidebar tab switching.
 */
function setupTabNavigation() {
    const navItems = document.querySelectorAll(".nav-item");
    const tabPanes = document.querySelectorAll(".tab-pane");

    navItems.forEach(item => {
        item.addEventListener("click", () => {
            const targetTab = item.getAttribute("data-tab");
            switchTab(targetTab);
        });
    });

    // Link from dashboard "View All Transactions"
    const viewAllTxns = document.getElementById("viewAllTransactionsBtn");
    if (viewAllTxns) {
        viewAllTxns.addEventListener("click", () => switchTab("transactions"));
    }
}

function switchTab(targetTabId) {
    const navItems = document.querySelectorAll(".nav-item");
    const tabPanes = document.querySelectorAll(".tab-pane");

    navItems.forEach(nav => {
        if (nav.getAttribute("data-tab") === targetTabId) {
            nav.classList.add("active");
        } else {
            nav.classList.remove("active");
        }
    });

    tabPanes.forEach(pane => {
        if (pane.id === `tab-${targetTabId}`) {
            pane.classList.add("active");
        } else {
            pane.classList.remove("active");
        }
    });

    // Update Header Title depending on current tab
    const pageTitle = document.getElementById("pageTitle");
    const pageSubtitle = document.getElementById("pageSubtitle");

    switch (targetTabId) {
        case "dashboard":
            pageTitle.innerText = "Plant Operations Dashboard";
            pageSubtitle.innerText = "Real-time spare parts stock & equipment repair status";
            break;
        case "inventory":
            pageTitle.innerText = "Spare Parts Inventory Catalog";
            pageSubtitle.innerText = "Comprehensive listing of all crusher, screen & vehicle components";
            break;
        case "barcode":
            pageTitle.innerText = "USB Barcode Scanner Terminal";
            pageSubtitle.innerText = "Scan physical parts tags or enter barcode manually for instant lookup";
            // Auto focus terminal input
            setTimeout(() => {
                const termInput = document.getElementById("terminalBarcodeInput");
                if (termInput) termInput.focus();
            }, 100);
            break;
        case "issue":
            pageTitle.innerText = "Issue Spare Parts for Breakdown / Service";
            pageSubtitle.innerText = "Deduct parts from warehouse stock and assign to machinery or haul trucks";
            break;
        case "return":
            pageTitle.innerText = "Return Parts to Warehouse";
            pageSubtitle.innerText = "Restock unused surplus or reconditioned components back into inventory";
            break;
        case "transactions":
            pageTitle.innerText = "Spare Parts Movement & Audit Log";
            pageSubtitle.innerText = "Full trail of issued and returned spare parts with equipment IDs";
            break;
        case "notifications":
            pageTitle.innerText = "Amazon SNS Alert Architecture";
            pageSubtitle.innerText = "Automated low-stock notification payloads and AWS integration setup";
            break;
    }
}

// ==============================================================================
// 5. DASHBOARD STATS & RECENT ACTIVITY
// ==============================================================================
function updateDashboard() {
    const products = getProducts();
    const transactions = getTransactions();

    // 1. Calculate KPI Metrics
    const totalProducts = products.length;
    const totalAvailableStock = products.reduce((sum, p) => sum + Number(p.quantity), 0);

    // Total issued parts count from transaction history
    const totalIssuedUnits = transactions
        .filter(t => t.type === "ISSUE")
        .reduce((sum, t) => sum + Number(t.quantity), 0);

    // Low stock products count
    const lowStockProducts = products.filter(p => Number(p.quantity) <= Number(p.minStock));

    // Update DOM counters
    document.getElementById("statTotalProducts").innerText = totalProducts;
    document.getElementById("statAvailableStock").innerText = totalAvailableStock;
    document.getElementById("statIssuedUnits").innerText = totalIssuedUnits;
    document.getElementById("statLowStock").innerText = lowStockProducts.length;

    // Badges
    const alertCountBadge = document.getElementById("alertCountBadge");
    const dashboardAlertBadge = document.getElementById("dashboardAlertBadge");
    if (alertCountBadge) alertCountBadge.innerText = lowStockProducts.length;
    if (dashboardAlertBadge) dashboardAlertBadge.innerText = `${lowStockProducts.length} Critical`;

    // 2. Render Low Stock Alerts Panel on Dashboard
    renderLowStockAlerts(lowStockProducts);

    // 3. Render Recent Transactions Table (Top 5)
    renderRecentTransactions(transactions.slice(0, 5));
}

function renderLowStockAlerts(lowStockProducts) {
    const container = document.getElementById("lowStockAlertList");
    if (!container) return;

    if (lowStockProducts.length === 0) {
        container.innerHTML = `
            <div class="empty-state-text" style="color: #34d399; padding: 20px 0;">
                ✓ All parts have healthy stock levels above minimum thresholds.
            </div>
        `;
        return;
    }

    container.innerHTML = lowStockProducts.map(p => `
        <div class="alert-item-card">
            <div class="alert-item-details">
                <strong>${escapeHtml(p.name)}</strong>
                <span>Barcode: <code>${escapeHtml(p.barcode)}</code> | Category: ${escapeHtml(p.category)}</span>
            </div>
            <div class="alert-item-stock">
                <div class="stock-numbers">${p.quantity} / ${p.minStock} min</div>
                <button class="btn btn-sm btn-secondary" data-action="issue" data-barcode="${escapeHtml(p.barcode)}">Quick Action</button>
            </div>
        </div>
    `).join("");
}

function renderRecentTransactions(recentTxns) {
    const tbody = document.getElementById("recentTransactionsTableBody");
    if (!tbody) return;

    if (recentTxns.length === 0) {
        tbody.innerHTML = `<tr><td colspan="8" class="empty-state-text">No parts issued or returned yet.</td></tr>`;
        return;
    }

    tbody.innerHTML = recentTxns.map(t => {
        const isIssue = t.type === "ISSUE";
        const badgeClass = isIssue ? "badge-danger" : "badge-success";
        const typeLabel = isIssue ? "Issued" : "Returned";
        const qtyPrefix = isIssue ? "-" : "+";

        return `
            <tr>
                <td><span class="badge ${badgeClass}">${typeLabel}</span></td>
                <td><strong>${escapeHtml(t.productName)}</strong></td>
                <td><code>${escapeHtml(t.barcode)}</code></td>
                <td><strong style="color: ${isIssue ? '#f87171' : '#34d399'}">${qtyPrefix}${t.quantity}</strong></td>
                <td>${escapeHtml(t.equipmentId || "-")} <small style="color:#94a3b8">(${escapeHtml(t.equipmentType || "")})</small></td>
                <td>${escapeHtml(t.reason || "-")}</td>
                <td>${escapeHtml(t.worker || "-")}</td>
                <td><small>${escapeHtml(t.timestamp)}</small></td>
            </tr>
        `;
    }).join("");
}

// ==============================================================================
// 6. INVENTORY LISTING, SEARCH & CATEGORY FILTERS
// ==============================================================================
function renderInventoryTable() {
    const products = getProducts();
    const tbody = document.getElementById("inventoryTableBody");
    if (!tbody) return;

    // Filters
    const searchQuery = document.getElementById("inventorySearchInput").value.trim().toLowerCase();
    const categoryFilter = document.getElementById("categoryFilterSelect").value;
    const stockFilter = document.getElementById("stockStatusFilterSelect").value;

    const filtered = products.filter(p => {
        // Search filter
        const matchesSearch = p.name.toLowerCase().includes(searchQuery) ||
            p.barcode.toLowerCase().includes(searchQuery) ||
            p.category.toLowerCase().includes(searchQuery);

        // Category filter
        const matchesCategory = (categoryFilter === "ALL") || (p.category === categoryFilter);

        // Stock status filter
        let matchesStock = true;
        const qty = Number(p.quantity);
        const min = Number(p.minStock);

        if (stockFilter === "LOW") {
            matchesStock = (qty <= min && qty > 0);
        } else if (stockFilter === "OUT") {
            matchesStock = (qty === 0);
        } else if (stockFilter === "OK") {
            matchesStock = (qty > min);
        }

        return matchesSearch && matchesCategory && matchesStock;
    });

    if (filtered.length === 0) {
        const emptyMessage = products.length === 0
            ? "No spare parts in inventory yet. Click '+ Add New Product' to add your spare parts."
            : "No spare parts matching current filters.";
        tbody.innerHTML = `<tr><td colspan="7" class="empty-state-text" style="padding: 30px;">${emptyMessage}</td></tr>`;
        return;
    }

    tbody.innerHTML = filtered.map(p => {
        const qty = Number(p.quantity);
        const min = Number(p.minStock);

        let statusBadge = "";
        if (qty === 0) {
            statusBadge = `<span class="badge badge-danger">Out of Stock</span>`;
        } else if (qty <= min) {
            statusBadge = `<span class="badge badge-warning">Low Stock (${qty} left)</span>`;
        } else {
            statusBadge = `<span class="badge badge-success">In Stock</span>`;
        }

        return `
            <tr>
                <td><code>${escapeHtml(p.barcode)}</code></td>
                <td><strong>${escapeHtml(p.name)}</strong></td>
                <td><span class="category-pill">${escapeHtml(p.category)}</span></td>
                <td><strong style="font-size: 1rem;">${qty}</strong></td>
                <td><span style="color: #94a3b8;">${min}</span></td>
                <td>${statusBadge}</td>
                <td>
                    <div style="display: flex; gap: 6px;">
                        <button class="btn btn-sm btn-primary" data-action="issue" data-barcode="${escapeHtml(p.barcode)}">Issue</button>
                        <button class="btn btn-sm btn-success" data-action="return" data-barcode="${escapeHtml(p.barcode)}">Return</button>
                        <button class="btn btn-sm btn-secondary" data-action="delete" data-barcode="${escapeHtml(p.barcode)}">Delete</button>
                    </div>
                </td>
            </tr>
        `;
    }).join("");
}

function setupInventoryFilters() {
    const searchInput = document.getElementById("inventorySearchInput");
    const categorySelect = document.getElementById("categoryFilterSelect");
    const stockSelect = document.getElementById("stockStatusFilterSelect");

    if (searchInput) searchInput.addEventListener("input", renderInventoryTable);
    if (categorySelect) categorySelect.addEventListener("change", renderInventoryTable);
    if (stockSelect) stockSelect.addEventListener("change", renderInventoryTable);
}

// ==============================================================================
// 7. PRODUCT CREATION (ADD PRODUCT FORM & MODAL)
// ==============================================================================
function setupModals() {
    const openBtn = document.getElementById("openAddProductModalBtn");
    const closeBtn = document.getElementById("closeAddProductModalBtn");
    const cancelBtn = document.getElementById("cancelAddProductModalBtn");
    const modal = document.getElementById("addProductModal");

    if (openBtn && modal) {
        openBtn.addEventListener("click", () => modal.classList.add("open"));
    }

    const closeModal = () => modal.classList.remove("open");

    if (closeBtn) closeBtn.addEventListener("click", closeModal);
    if (cancelBtn) cancelBtn.addEventListener("click", closeModal);

    // Close on clicking backdrop
    modal.addEventListener("click", (e) => {
        if (e.target === modal) closeModal();
    });
}


async function setupProductForm() {
    const form = document.getElementById("addProductForm");
    if (!form) return;

    form.addEventListener("submit", async (e) => {
        e.preventDefault();

        const name = document.getElementById("newProductName").value.trim();
        const barcode = document.getElementById("newProductBarcode").value.trim().toUpperCase();
        const category = document.getElementById("newProductCategory").value;
        const quantity = parseInt(document.getElementById("newProductQuantity").value, 10);
        const minStock = parseInt(document.getElementById("newProductMinStock").value, 10);

        if (!name || !barcode || !category || isNaN(quantity) || isNaN(minStock)) {
            showToast("Please fill all required fields correctly.", "danger");
            return;
        }

        const products = getProducts();

        const existing = products.find(p => p.barcode.toUpperCase() === barcode);

        if (existing) {
            showToast(`Product with Barcode "${barcode}" already exists (${existing.name}).`, "danger");
            return;
        }

        const newProduct = {
            id: barcode,
            barcode: barcode,
            name: name,
            category: category,
            quantity: quantity,
            minStock: minStock
        };

        try {
            const response = await fetch(
                "https://44glwkead8.execute-api.us-west-1.amazonaws.com/dev/api/post/scan",
                {
                    method: "POST",
                    headers: {
                        "Content-Type": "application/json"
                    },
                    body: JSON.stringify({
                        barcodeId: barcode,
                        partName: name,
                        category: category,
                        availableQty: quantity,
                        minRequired: minStock
                    })
                }
            );

            if (!response.ok) {
                throw new Error(await response.text());
            }

            products.push(newProduct);
            saveProducts(products);

            document.getElementById("addProductModal").classList.remove("open");
            form.reset();

            refreshAllViews();
            showToast(`Spare part "${name}" saved successfully!`, "success");
            playSuccessBeep();

            if (quantity <= minStock) {
                AmazonSNS.publishLowStockAlert(newProduct);
            }

        } catch (error) {
            console.error("AWS save error:", error);
            showToast("Could not save product to AWS. Check the connection.", "danger");
        }
    });
}



async function deleteProduct(barcode) {

    const products = getProducts();

    const product = products.find(p => p.barcode === barcode);

    if (!product) {
        showToast("Product not found in local inventory.", "danger");
        return;
    }

    if (!confirm(
        `Are you sure you want to delete "${product.name}" (${barcode}) from inventory?`
    )) {
        return;
    }

    try {

        // Send DELETE request to AWS Lambda
        const response = await fetch(
            "https://44glwkead8.execute-api.us-west-1.amazonaws.com/dev/api/delete/product?productId=" +
            encodeURIComponent(barcode),
            {
                method: "DELETE"
            }
        );

        const responseMessage = await response.text();

        // Check whether AWS successfully deleted the product
        if (!response.ok) {
            throw new Error(responseMessage || "AWS deletion failed.");
        }

        // Delete from browser LocalStorage only after AWS confirms success
        const updatedProducts = products.filter(
            p => p.barcode !== barcode
        );

        saveProducts(updatedProducts);

        // Refresh website screens
        refreshAllViews();

        showToast(
            `Product "${product.name}" deleted successfully from AWS and website!`,
            "success"
        );

        playSuccessBeep();

        console.log("AWS Delete Response:", responseMessage);

    } catch (error) {

        console.error("Delete Product Error:", error);

        showToast(
            "Could not delete product from AWS: " + error.message,
            "danger"
        );
    }
}


// ==============================================================================
// 8. BARCODE SCANNING (PHYSICAL USB SCANNER & MANUAL LOOKUP)
// ==============================================================================
/**
 * Physical USB Barcode Scanner support:
 * Standard USB scanners emulate a USB keyboard. When a barcode is read,
 * the scanner sends rapid keypresses followed by an Enter key event.
 * By listening for 'keyup' on Enter or input submission, we instantly resolve the part!
 */
function setupBarcodeScanner() {
    // 1. Dashboard Quick Scan
    const quickInput = document.getElementById("quickBarcodeInput");
    const quickBtn = document.getElementById("btnQuickBarcodeSearch");
    const quickResult = document.getElementById("quickScanResult");

    const handleQuickScan = () => {
        const barcode = quickInput.value.trim().toUpperCase();
        if (!barcode) return;
        renderBarcodeResult(barcode, quickResult);
    };

    if (quickInput) {
        quickInput.addEventListener("keyup", (e) => {
            if (e.key === "Enter") handleQuickScan();
        });
    }
    if (quickBtn) quickBtn.addEventListener("click", handleQuickScan);

    // 2. Dedicated Scanner Terminal Tab
    const termInput = document.getElementById("terminalBarcodeInput");
    const termBtn = document.getElementById("btnTerminalScan");
    const termResult = document.getElementById("terminalResultContainer");

    const handleTerminalScan = () => {
        const barcode = termInput.value.trim().toUpperCase();
        if (!barcode) return;
        renderBarcodeResult(barcode, termResult);
    };

    if (termInput) {
        termInput.addEventListener("keyup", (e) => {
            if (e.key === "Enter") handleTerminalScan();
        });
    }
    if (termBtn) termBtn.addEventListener("click", handleTerminalScan);
}

function renderBarcodeResult(barcode, targetContainer) {
    const products = getProducts();
    const product = products.find(p => p.barcode.toUpperCase() === barcode);

    if (!product) {
        playErrorBeep();
        targetContainer.innerHTML = `
            <div class="empty-state-text" style="color: #f87171;">
                ⚠️ No spare part found with Barcode ID: <strong>"${escapeHtml(barcode)}"</strong>.<br>
                Please check the tag or add this item to the catalog first.
            </div>
        `;
        showToast(`Barcode "${barcode}" not found in catalog.`, "danger");
        return;
    }

    playSuccessBeep();
    const isLow = Number(product.quantity) <= Number(product.minStock);
    const badge = isLow ? `<span class="badge badge-warning">Low Stock</span>` : `<span class="badge badge-success">In Stock</span>`;

    targetContainer.innerHTML = `
        <div class="matched-product-card">
            <div class="matched-product-header">
                <div>
                    <h4>${escapeHtml(product.name)}</h4>
                    <span class="category-badge">${escapeHtml(product.category)}</span>
                </div>
                ${badge}
            </div>
            <div class="matched-details-grid">
                <div class="matched-stat">
                    <label>Barcode ID</label>
                    <strong><code>${escapeHtml(product.barcode)}</code></strong>
                </div>
                <div class="matched-stat">
                    <label>Available Stock</label>
                    <strong style="color: ${isLow ? '#f59e0b' : '#34d399'}; font-size: 1.2rem;">${product.quantity} units</strong>
                </div>
                <div class="matched-stat">
                    <label>Min. Threshold</label>
                    <strong>${product.minStock} units</strong>
                </div>
            </div>
            <div class="matched-actions">
                <button class="btn btn-primary" data-action="issue" data-barcode="${escapeHtml(product.barcode)}">
                    Issue Part to Equipment
                </button>
                <button class="btn btn-success" data-action="return" data-barcode="${escapeHtml(product.barcode)}">
                    Return Part
                </button>
            </div>
        </div>
    `;

    showToast(`Found: ${product.name} (${product.quantity} available)`, "info");
}

// ==============================================================================
// 9. ISSUE PARTS (VEHICLE / CRUSHER PLANT MAINTENANCE)
// ==============================================================================
function setupIssuePartForm() {
    const form = document.getElementById("issuePartForm");
    const select = document.getElementById("issueProductSelect");
    const stockHint = document.getElementById("issueSelectedStockHint");
    const qtyInput = document.getElementById("issueQuantity");

    // Dynamic stock hint when selecting product
    if (select) {
        select.addEventListener("change", () => {
            const barcode = select.value;
            if (!barcode) {
                stockHint.innerText = "Select a product to view currently available units.";
                stockHint.style.color = "#64748b";
                return;
            }
            const products = getProducts();
            const product = products.find(p => p.barcode === barcode);
            if (product) {
                const isLow = Number(product.quantity) <= Number(product.minStock);
                stockHint.innerText = `Available in Storeroom: ${product.quantity} units (Min threshold: ${product.minStock})`;
                stockHint.style.color = isLow ? "#f59e0b" : "#34d399";
                qtyInput.max = product.quantity;
            }
        });
    }

    if (form) {
        form.addEventListener("submit", (e) => {
            e.preventDefault();

            const barcode = document.getElementById("issueProductSelect").value;
            const equipmentType = document.getElementById("issueEquipmentType").value;
            const equipmentId = document.getElementById("issueEquipmentId").value.trim().toUpperCase();
            const reason = document.getElementById("issueReason").value;
            const quantity = parseInt(document.getElementById("issueQuantity").value, 10);
            const worker = document.getElementById("issueWorkerName").value.trim();

            if (!barcode || !equipmentType || !equipmentId || !reason || isNaN(quantity) || quantity <= 0 || !worker) {
                showToast("Please provide all required issue details.", "danger");
                return;
            }

            const products = getProducts();
            const productIndex = products.findIndex(p => p.barcode === barcode);

            if (productIndex === -1) {
                showToast("Product not found in inventory.", "danger");
                return;
            }

            const product = products[productIndex];

            // Validation: Cannot issue more than available
            if (quantity > product.quantity) {
                playErrorBeep();
                showToast(`Cannot issue ${quantity} units! Only ${product.quantity} units are available.`, "danger");
                return;
            }

            // Deduct stock
            product.quantity = Number(product.quantity) - quantity;
            saveProducts(products);

            // Record transaction
            const transaction = {
                id: "TXN-" + Date.now(),
                type: "ISSUE",
                barcode: product.barcode,
                productName: product.name,
                quantity: quantity,
                equipmentType: equipmentType,
                equipmentId: equipmentId,
                reason: reason,
                worker: worker,
                timestamp: formatDateTime(new Date())
            };
            recordTransaction(transaction);

            // Check Low Stock Threshold & Trigger AWS SNS
            if (product.quantity <= product.minStock) {
                AmazonSNS.publishLowStockAlert(product);
            }

            // Reset form
            form.reset();
            stockHint.innerText = "Select a product to view currently available units.";
            stockHint.style.color = "#64748b";

            // Refresh UI
            refreshAllViews();
            playSuccessBeep();
            showToast(`Successfully issued ${quantity}x ${product.name} for ${equipmentId}!`, "success");

            // Switch to dashboard
            setTimeout(() => switchTab("dashboard"), 1200);
        });
    }
}

// ==============================================================================
// 10. RETURN PARTS (RESTOCKING SURPLUS OR SALVAGED SPARES)
// ==============================================================================

/**
 * Calculates how many units of a spare part are currently issued / in-use across the plant.
 * Outstanding = (Total Issued) - (Total Returned)
 * Prevents returning parts that were never issued.
 */
function getOutstandingIssued(barcode) {
    const transactions = getTransactions();
    const issued = transactions
        .filter(t => t.barcode === barcode && t.type === "ISSUE")
        .reduce((sum, t) => sum + Number(t.quantity), 0);
    const returned = transactions
        .filter(t => t.barcode === barcode && t.type === "RETURN")
        .reduce((sum, t) => sum + Number(t.quantity), 0);
    return Math.max(0, issued - returned);
}

function setupReturnPartForm() {
    const form = document.getElementById("returnPartForm");
    const select = document.getElementById("returnProductSelect");
    const stockHint = document.getElementById("returnSelectedStockHint");
    const qtyInput = document.getElementById("returnQuantity");

    if (select) {
        select.addEventListener("change", () => {
            const barcode = select.value;
            if (!barcode) {
                stockHint.innerText = "Select a product to view current stock level.";
                stockHint.style.color = "#64748b";
                if (qtyInput) qtyInput.removeAttribute("max");
                return;
            }
            const products = getProducts();
            const product = products.find(p => p.barcode === barcode);
            const outstanding = getOutstandingIssued(barcode);

            if (product) {
                if (outstanding === 0) {
                    stockHint.innerText = `Current Storeroom Stock: ${product.quantity} units | Outstanding in Field: 0 units (No units of this part are currently issued to equipment).`;
                    stockHint.style.color = "#ef4444";
                    if (qtyInput) qtyInput.max = 0;
                } else {
                    stockHint.innerText = `Current Storeroom Stock: ${product.quantity} units | Currently Issued in Field: ${outstanding} units (Max returnable: ${outstanding}).`;
                    stockHint.style.color = "#38bdf8";
                    if (qtyInput) qtyInput.max = outstanding;
                }
            }
        });
    }

    if (form) {
        form.addEventListener("submit", (e) => {
            e.preventDefault();

            const barcode = document.getElementById("returnProductSelect").value;
            const quantity = parseInt(document.getElementById("returnQuantity").value, 10);
            const worker = document.getElementById("returnWorkerName").value.trim();
            const reason = document.getElementById("returnReason").value;

            if (!barcode || isNaN(quantity) || quantity <= 0 || !worker || !reason) {
                showToast("Please provide all required return details.", "danger");
                return;
            }

            const products = getProducts();
            const productIndex = products.findIndex(p => p.barcode === barcode);

            if (productIndex === -1) {
                showToast("Product not found in inventory.", "danger");
                return;
            }

            const product = products[productIndex];
            const outstanding = getOutstandingIssued(barcode);

            // PRIORITY 1 VALIDATION: Prevent returning more than outstanding issued units
            if (outstanding === 0) {
                playErrorBeep();
                showToast(`Cannot return "${product.name}": 0 units are currently issued or outstanding in the plant.`, "danger");
                return;
            }

            if (quantity > outstanding) {
                playErrorBeep();
                showToast(`Cannot return ${quantity} units! Only ${outstanding} units of "${product.name}" are currently issued in the field.`, "danger");
                return;
            }

            // Increase stock
            product.quantity = Number(product.quantity) + quantity;
            saveProducts(products);

            // Record transaction with non-colliding ID
            const transaction = {
                id: "TXN-" + Date.now(),
                type: "RETURN",
                barcode: product.barcode,
                productName: product.name,
                quantity: quantity,
                equipmentType: "Warehouse Restock",
                equipmentId: "STORE-RETURN",
                reason: reason,
                worker: worker,
                timestamp: formatDateTime(new Date())
            };
            recordTransaction(transaction);

            // Reset form
            form.reset();
            stockHint.innerText = "Select a product to view current stock level.";
            stockHint.style.color = "#64748b";
            if (qtyInput) qtyInput.removeAttribute("max");

            // Refresh UI
            refreshAllViews();
            playSuccessBeep();
            showToast(`Restocked ${quantity}x ${product.name}. New stock: ${product.quantity}!`, "success");

            // Switch to dashboard
            setTimeout(() => switchTab("dashboard"), 1200);
        });
    }
}

// Populate product dropdowns for Issue and Return forms
function populateProductDropdowns() {
    const products = getProducts();
    const issueSelect = document.getElementById("issueProductSelect");
    const returnSelect = document.getElementById("returnProductSelect");

    if (issueSelect) {
        issueSelect.innerHTML = `
            <option value="">-- Choose Spare Part (Barcode & Name) --</option>
            ${products.map(p => {
            const isOutOfStock = p.quantity === 0;
            return `
                    <option value="${escapeHtml(p.barcode)}" ${isOutOfStock ? 'disabled' : ''}>
                        [${escapeHtml(p.barcode)}] ${escapeHtml(p.name)} (${isOutOfStock ? 'OUT OF STOCK' : p.quantity + ' available'})
                    </option>
                `;
        }).join("")}
        `;
    }

    if (returnSelect) {
        returnSelect.innerHTML = `
            <option value="">-- Choose Spare Part (Barcode & Name) --</option>
            ${products.map(p => {
            const outstanding = getOutstandingIssued(p.barcode);
            return `
                    <option value="${escapeHtml(p.barcode)}">
                        [${escapeHtml(p.barcode)}] ${escapeHtml(p.name)} (${outstanding} currently issued in field)
                    </option>
                `;
        }).join("")}
        `;
    }
}

// Global action listeners for safe event delegation (prevents quote-breaking bugs)
function setupGlobalActionListeners() {
    document.addEventListener("click", (e) => {
        const btn = e.target.closest("button[data-action]");
        if (!btn) return;

        const action = btn.getAttribute("data-action");
        const barcode = btn.getAttribute("data-barcode");
        if (!barcode) return;

        if (action === "issue") {
            quickIssueFromBarcode(barcode);
        } else if (action === "return") {
            quickReturnFromBarcode(barcode);
        } else if (action === "delete") {
            deleteProduct(barcode);
        }
    });
}

// Shortcuts to quick-fill Issue and Return forms from tables/scanner
window.quickIssueFromBarcode = function (barcode) {
    switchTab("issue");
    const select = document.getElementById("issueProductSelect");
    if (select) {
        select.value = barcode;
        select.dispatchEvent(new Event("change"));
    }
};

window.quickReturnFromBarcode = function (barcode) {
    switchTab("return");
    const select = document.getElementById("returnProductSelect");
    if (select) {
        select.value = barcode;
        select.dispatchEvent(new Event("change"));
    }
};

// ==============================================================================
// 11. TRANSACTION HISTORY VIEW & FILTERS
// ==============================================================================
function renderTransactionsTable() {
    const transactions = getTransactions();
    const tbody = document.getElementById("fullTransactionsTableBody");
    if (!tbody) return;

    const searchQuery = document.getElementById("transactionSearchInput").value.trim().toLowerCase();
    const typeFilter = document.getElementById("transactionTypeFilter").value;

    const filtered = transactions.filter(t => {
        const matchesSearch = t.productName.toLowerCase().includes(searchQuery) ||
            t.barcode.toLowerCase().includes(searchQuery) ||
            t.worker.toLowerCase().includes(searchQuery) ||
            (t.equipmentId && t.equipmentId.toLowerCase().includes(searchQuery)) ||
            (t.reason && t.reason.toLowerCase().includes(searchQuery));

        const matchesType = (typeFilter === "ALL") || (t.type === typeFilter);

        return matchesSearch && matchesType;
    });

    if (filtered.length === 0) {
        tbody.innerHTML = `<tr><td colspan="9" class="empty-state-text" style="padding: 30px;">No transaction records found matching filters.</td></tr>`;
        return;
    }

    tbody.innerHTML = filtered.map(t => {
        const isIssue = t.type === "ISSUE";
        const badgeClass = isIssue ? "badge-danger" : "badge-success";
        const typeLabel = isIssue ? "Issued" : "Returned";
        const qtyPrefix = isIssue ? "-" : "+";

        return `
            <tr>
                <td><code>${escapeHtml(t.id || "-")}</code></td>
                <td><span class="badge ${badgeClass}">${typeLabel}</span></td>
                <td><strong>${escapeHtml(t.productName)}</strong></td>
                <td><code>${escapeHtml(t.barcode)}</code></td>
                <td><strong style="color: ${isIssue ? '#f87171' : '#34d399'}">${qtyPrefix}${t.quantity}</strong></td>
                <td>${escapeHtml(t.equipmentId || "-")} <small style="color:#94a3b8">(${escapeHtml(t.equipmentType || "")})</small></td>
                <td>${escapeHtml(t.reason || "-")}</td>
                <td>${escapeHtml(t.worker || "-")}</td>
                <td><small>${escapeHtml(t.timestamp)}</small></td>
            </tr>
        `;
    }).join("");
}

function setupTransactionFilters() {
    const searchInput = document.getElementById("transactionSearchInput");
    const typeFilter = document.getElementById("transactionTypeFilter");
    const clearBtn = document.getElementById("btnClearHistory");

    if (searchInput) searchInput.addEventListener("input", renderTransactionsTable);
    if (typeFilter) typeFilter.addEventListener("change", renderTransactionsTable);

    if (clearBtn) {
        clearBtn.addEventListener("click", () => {
            if (confirm("Clear transaction audit log? This cannot be undone.")) {
                localStorage.setItem(STORAGE_KEYS.TRANSACTIONS, JSON.stringify([]));
                refreshAllViews();
                showToast("Transaction history cleared.", "info");
            }
        });
    }
}

// ==============================================================================
// 12. UTILITIES: TOASTS, AUDIO BEEP & HELPERS
// ==============================================================================

/**
 * Refreshes all screens, tables, and dropdowns.
 */
function refreshAllViews() {
    updateDashboard();
    renderInventoryTable();
    populateProductDropdowns();
    renderTransactionsTable();
}

/**
 * Displays floating notification toast in bottom right.
 */
function showToast(message, type = "info") {
    const container = document.getElementById("toastContainer");
    if (!container) return;

    const toast = document.createElement("div");
    toast.className = `toast toast-${type}`;
    toast.innerHTML = `<span>${escapeHtml(message)}</span>`;

    container.appendChild(toast);

    setTimeout(() => {
        toast.style.opacity = "0";
        toast.style.transform = "translateX(100%)";
        toast.style.transition = "all 0.3s ease-out";
        setTimeout(() => toast.remove(), 300);
    }, 3500);
}

/**
 * Web Audio API synthesizer for Barcode Scanner confirmation beep.
 * Zero external audio files required!
 */
function playSuccessBeep() {
    try {
        const AudioCtx = window.AudioContext || window.webkitAudioContext;
        if (!AudioCtx) return;
        const ctx = new AudioCtx();
        const osc = ctx.createOscillator();
        const gain = ctx.createGain();

        osc.type = "sine";
        osc.frequency.setValueAtTime(1760, ctx.currentTime); // High pitch A6 beep
        gain.gain.setValueAtTime(0.1, ctx.currentTime);
        gain.gain.exponentialRampToValueAtTime(0.01, ctx.currentTime + 0.1);

        osc.connect(gain);
        gain.connect(ctx.destination);

        osc.start();
        osc.stop(ctx.currentTime + 0.1);
    } catch (e) {
        // AudioContext not allowed before user interaction in some browsers
    }
}

function playErrorBeep() {
    try {
        const AudioCtx = window.AudioContext || window.webkitAudioContext;
        if (!AudioCtx) return;
        const ctx = new AudioCtx();
        const osc = ctx.createOscillator();
        const gain = ctx.createGain();

        osc.type = "sawtooth";
        osc.frequency.setValueAtTime(220, ctx.currentTime); // Low buzz
        gain.gain.setValueAtTime(0.15, ctx.currentTime);
        gain.gain.exponentialRampToValueAtTime(0.01, ctx.currentTime + 0.25);

        osc.connect(gain);
        gain.connect(ctx.destination);

        osc.start();
        osc.stop(ctx.currentTime + 0.25);
    } catch (e) {
        // AudioContext silent fail
    }
}

/**
 * Helper to escape HTML characters and prevent XSS.
 */
function escapeHtml(str) {
    if (!str && str !== 0) return "";
    return String(str)
        .replace(/&/g, "&amp;")
        .replace(/</g, "&lt;")
        .replace(/>/g, "&gt;")
        .replace(/"/g, "&quot;")
        .replace(/'/g, "&#039;");
}

/**
 * Formats JS Date to YYYY-MM-DD HH:MM:SS
 */
function formatDateTime(d) {
    const pad = n => String(n).padStart(2, "0");
    const year = d.getFullYear();
    const month = pad(d.getMonth() + 1);
    const day = pad(d.getDate());
    const hours = pad(d.getHours());
    const mins = pad(d.getMinutes());
    const secs = pad(d.getSeconds());
    return `${year}-${month}-${day} ${hours}:${mins}:${secs}`;
}
