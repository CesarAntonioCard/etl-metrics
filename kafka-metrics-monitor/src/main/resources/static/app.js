const pathParts = window.location.pathname.split('/');
if (pathParts[pathParts.length - 1].includes('.')) {
    pathParts.pop();
}
const contextPath = pathParts.join('/');
const API_BASE = window.location.protocol === 'file:'
    ? 'http://localhost:8080/etl-metrics/api/metrics'
    : (contextPath.endsWith('/') ? contextPath + 'api/metrics' : contextPath + '/api/metrics');


// Throttling helper for high-frequency real-time calls (supports trailing edge execution)
function throttle(func, limit) {
    let throttling = false;
    let pending = false;
    let pendingArgs = null;
    let pendingContext = null;

    return function (...args) {
        if (throttling) {
            pending = true;
            pendingArgs = args;
            pendingContext = this;
            return;
        }

        func.apply(this, args);
        throttling = true;

        const executePending = () => {
            setTimeout(() => {
                if (pending) {
                    func.apply(pendingContext, pendingArgs);
                    pending = false;
                    pendingArgs = null;
                    pendingContext = null;
                    executePending();
                } else {
                    throttling = false;
                }
            }, limit);
        };

        executePending();
    };
}


// Intercept global fetch to show loader overlay only for database reset request
(function () {
    const originalFetch = window.fetch;

    function showGlobalLoader(show, message = 'Cargando datos del servidor...') {
        const loader = document.getElementById('global-loader');
        if (loader) {
            const textEl = loader.querySelector('.global-loader-text');
            if (textEl) {
                textEl.textContent = message;
            }
            if (show) {
                loader.classList.add('show');
            } else {
                loader.classList.remove('show');
            }
        }
    }

    window.fetch = async function (...args) {
        const isReset = args[0] && typeof args[0] === 'string' && args[0].includes('/reset');

        if (isReset) {
            showGlobalLoader(true, 'Limpiando datos del servidor...');
        }

        try {
            const response = await originalFetch(...args);
            return response;
        } finally {
            if (isReset) {
                showGlobalLoader(false);
            }
        }
    };
})();


// Local cache / state
let globalMetricsData = null;
let topicsData = [];
let dltData = [];
let dltDataStale = true;
let dltTotalItems = 0;
let dltTotalPages = 0;
let refreshIntervalId = null;
let sseSource = null;
let dltCurrentPage = 1;
let dltPageSize = 25;
let topicsCurrentPage = 1;
let topicsPageSize = 10;
let topicsSortKey = 'topic';
let topicsSortDir = 'asc';

// Levels & processing runs state variables
let levelRuns = [];
let activeLevelRun = null;
let activeLevelIntervalId = null;
let levelRunsSortKey = 'lastUpdated';
let levelRunsSortDir = 'desc';
let expandedLevelRunIds = new Set();
let levelRunChartModes = {}; // e.g. { runId: 'bar' | 'circle' }
let lastLevelTimerTick = null;
let currentActionsState = ''; // 'running', 'paused', 'stopped'

// Throttled API wrappers to prevent network flooding during high SSE throughput
const throttledFetchGlobalMetrics = throttle(fetchGlobalMetrics, 5000);
const throttledFetchTopics = throttle(fetchTopics, 5000);
const throttledFetchDltList = throttle(fetchDltList, 5000);

// Throttled render functions to prevent browser freeze due to high-frequency SSE DOM rebuilding
const throttledRenderDashboard = throttle(() => {
    renderDashboardSummary();
    renderMicroserviceHealthChecklist();
    renderMicroservicesView();
}, 800);

const throttledRenderTopics = throttle(() => {
    renderTopicsTable();
}, 800);

const throttledRenderDlt = throttle(() => {
    populateDltDropdownFilters();
    renderDltSummaryStats();
    renderDltTable();
    renderMicroserviceHealthChecklist();
    renderMicroservicesView();
}, 800);

// AbortControllers to manage in-flight requests
let globalMetricsAbortController = null;
let topicsAbortController = null;
let dltListAbortController = null;
let dltRealtimeAbortController = null;
let sseAutoCloseTimeout = null;
let sseKeepAliveExplicit = false;
let sseInactivityTimeoutId = null;
let sseDisconnectCountdownTimeoutId = null;
let currentModalCleanup = null;
let modalHideTimeoutId = null;
let sseInactivityCountdownInterval = null;
let sseConnectionLossCountdownInterval = null;
let sseConnectionLossTimeoutId = null;
let isShowingInactivityModal = false;
let isShowingConnectionLossModal = false;
let silentReconnectTimeoutId = null;

// Activity detection state
let lastTotalReceived = null;
let trafficActivityTimeoutId = null;
let inactivityPromptShownThisLaunch = false;

// Metric increment tracking state
let prevSuccessCount = null;
let prevDltCount = null;
let successBadgeTimeout = null;
let dltBadgeTimeout = null;

// UI Persistence states across refreshes
let expandedDltIds = new Set();
let selectedDltIds = new Set();
let dltItemsCache = new Map();
let actionLogs = [];

// Global DLT console filter states
let dltFilterMs = '';
let dltFilterTopic = '';
let dltFilterStatus = '';
let dltFilterType = '';
let dltFilterSearch = '';

// Global DLT console filter modes (INCLUDE / EXCLUDE)
let dltFilterMsMode = 'INCLUDE';
let dltFilterTopicMode = 'INCLUDE';
let dltFilterStatusMode = 'INCLUDE';
let dltFilterTypeMode = 'INCLUDE';

// Loading spinner helper
function toggleButtonLoading(btn, isLoading, loadingText = 'Procesando...') {
    if (!btn) return;
    if (isLoading) {
        btn.classList.add('btn-loading');
        btn.disabled = true;
        if (!btn.getAttribute('data-original-html')) {
            btn.setAttribute('data-original-html', btn.innerHTML);
        }
        btn.innerHTML = `<i data-lucide="loader-2" class="spin" style="width: 12px; height: 12px; margin-right: 4px;"></i> ${loadingText}`;
        if (window.lucide) window.lucide.createIcons();
    } else {
        btn.classList.remove('btn-loading');
        btn.disabled = false;
        const originalHtml = btn.getAttribute('data-original-html');
        if (originalHtml) {
            btn.innerHTML = originalHtml;
        }
        if (window.lucide) window.lucide.createIcons();
    }
}

// Active activity badges update
function checkMetricIncrements() {
    if (!globalMetricsData) return;

    const currentSuccess = globalMetricsData.totalMsgSuccessfully || 0;
    const currentDlt = globalMetricsData.totalMsgDLQRemaining || 0;

    if (prevSuccessCount !== null && currentSuccess > prevSuccessCount) {
        const badge = document.getElementById('lbl-success-status-badge');
        if (badge) {
            badge.style.display = 'inline-block';
            if (successBadgeTimeout) clearTimeout(successBadgeTimeout);
            successBadgeTimeout = setTimeout(() => {
                badge.style.display = 'none';
            }, 10000);
        }
    }
    prevSuccessCount = currentSuccess;

    if (prevDltCount !== null && currentDlt > prevDltCount) {
        const badge = document.getElementById('lbl-dlt-status-badge');
        if (badge) {
            badge.style.display = 'inline-block';
            if (dltBadgeTimeout) clearTimeout(dltBadgeTimeout);
            dltBadgeTimeout = setTimeout(() => {
                badge.style.display = 'none';
            }, 10000);
        }
    }
    prevDltCount = currentDlt;
}

// Initial loading sequence
document.addEventListener('DOMContentLoaded', async () => {
    lucide.createIcons();
    initTabNavigation();
    initControlListeners();
    initRefreshMechanism();
    initLevelFlowControls(); // Initialize level flow selector and inputs
    restoreSidebarState();
    logAction('Monitoreo inicializado.');
    loadAllData();
    await loadLevels();
    await loadLevelRuns(); // Load level runs from database

    // Visibility change listener to handle background tab behavior
    document.addEventListener('visibilitychange', () => {
        if (document.visibilityState === 'visible') {
            if (!sseSource) {
                if (silentReconnectTimeoutId) {
                    clearTimeout(silentReconnectTimeoutId);
                    silentReconnectTimeoutId = null;
                }
                logAction("Pestaña activa detectada. Reestableciendo conexión...");
                connectSSE();
                loadAllData();
            } else {
                resetSseInactivityTimer();
            }
        }
    });
});

// Tab Navigation management
function initTabNavigation() {
    const menuItems = document.querySelectorAll('.menu-item');
    const viewPanes = document.querySelectorAll('.view-pane');
    const pageViewTitle = document.getElementById('page-view-title');

    menuItems.forEach(item => {
        item.addEventListener('click', (e) => {
            e.preventDefault();
            menuItems.forEach(i => i.classList.remove('active'));
            viewPanes.forEach(p => p.classList.remove('active'));

            item.classList.add('active');
            const targetId = item.getAttribute('data-target');
            const activePane = document.getElementById(targetId);
            activePane.classList.add('active');

            const tabText = item.querySelector('span').textContent;
            pageViewTitle.textContent = tabText;

            // Render views on demand to improve interface responsiveness
            if (targetId === 'view-dashboard') {
                renderDashboardSummary();
                renderMicroserviceHealthChecklist();
            } else if (targetId === 'view-microservices') {
                renderMicroservicesView();
            } else if (targetId === 'view-topics') {
                renderTopicsTable();
            } else if (targetId === 'view-dlt') {
                if (dltDataStale) {
                    dltDataStale = false;
                    fetchDltList(true, true, false);
                } else {
                    renderDltSummaryStats();
                    renderDltTable();
                }
            } else if (targetId === 'view-level-summary') {
                renderLevelSummaryTable();
            }
        });
    });
}

// Sidebar collapse state restoration
function restoreSidebarState() {
    if (localStorage.getItem('sidebar-collapsed') === 'true') {
        document.body.classList.add('sidebar-collapsed');
    }
}

// Custom Modal Controller (Promise-based overlay replacing native alert/confirm popups)
function showConfirmModal(title, message, type = 'info', actionText = null, cancelText = null, showInput = false, inputPlaceholder = 'Escriba aquí...', inputDefaultValue = '', extraCancelText = null, showReprocessOptions = false, originalTopicName = null, headerType = null, batchInfo = null) {
    if (modalHideTimeoutId) {
        clearTimeout(modalHideTimeoutId);
        modalHideTimeoutId = null;
    }
    if (typeof currentModalCleanup === 'function') {
        currentModalCleanup(false);
    }
    return new Promise((resolve) => {
        const modal = document.getElementById('custom-confirm-modal');
        const box = document.getElementById('confirm-modal-box');
        const titleEl = document.getElementById('confirm-modal-title');
        const msgEl = document.getElementById('confirm-modal-message');
        const iconBg = document.getElementById('confirm-modal-icon-bg');
        const icon = document.getElementById('confirm-modal-icon');
        const btnAction = document.getElementById('btn-confirm-action');
        const btnCancel = document.getElementById('btn-confirm-cancel');
        const btnCancelExtra = document.getElementById('btn-confirm-cancel-extra');
        const inputEl = document.getElementById('confirm-modal-input');

        titleEl.textContent = title;
        msgEl.innerHTML = message;

        btnAction.className = 'btn btn-sm';
        btnCancel.textContent = cancelText || 'Cancelar';

        if (btnCancelExtra) {
            if (extraCancelText) {
                btnCancelExtra.textContent = extraCancelText;
                btnCancelExtra.style.display = 'block';
            } else {
                btnCancelExtra.style.display = 'none';
            }
        }

        if (inputEl) {
            if (showInput) {
                inputEl.style.display = 'block';
                inputEl.placeholder = inputPlaceholder;
                inputEl.value = inputDefaultValue;
                setTimeout(() => inputEl.focus(), 50);
            } else {
                inputEl.style.display = 'none';
            }
        }
        const reprocessContainer = document.getElementById('confirm-modal-reprocess-container');
        const selectTopicType = document.getElementById('select-reprocess-topic-type');
        const warningBox = document.getElementById('reprocess-warning-box');
        const warningText = document.getElementById('reprocess-warning-text');
        const chkReconfirm = document.getElementById('chk-reprocess-reconfirm');
        const headerTypeDisplay = document.getElementById('reprocess-header-type-display');
        const headerTypeVal = document.getElementById('reprocess-header-type-val');
        const inputHeaderType = document.getElementById('input-reprocess-header-type');
        const containerCustomTopic = document.getElementById('container-reprocess-custom-topic');
        const inputCustomTopic = document.getElementById('input-reprocess-custom-topic');

        const batchInfoContainer = document.getElementById('confirm-modal-batch-info');
        const batchSendCount = document.getElementById('batch-send-count');
        const batchNoHeaderWarning = document.getElementById('batch-no-header-warning');
        const batchNoHeaderCount = document.getElementById('batch-no-header-count');
        const btnToggleNoHeaderList = document.getElementById('btn-toggle-no-header-list');
        const batchNoHeaderListContainer = document.getElementById('batch-no-header-list-container');
        const batchNoHeaderIdsTextarea = document.getElementById('batch-no-header-ids');
        const btnCopyNoHeaderIds = document.getElementById('btn-copy-no-header-ids');

        if (batchInfoContainer) {
            if (batchInfo) {
                batchInfoContainer.style.display = 'flex';
                if (batchSendCount) batchSendCount.textContent = formatNum(batchInfo.sendCount);

                if (batchInfo.noHeaderIds && batchInfo.noHeaderIds.length > 0) {
                    if (batchNoHeaderWarning) batchNoHeaderWarning.style.display = 'flex';
                    if (batchNoHeaderCount) batchNoHeaderCount.textContent = formatNum(batchInfo.noHeaderIds.length);
                    if (batchNoHeaderIdsTextarea) {
                        batchNoHeaderIdsTextarea.value = batchInfo.noHeaderIds.join(', ');
                    }
                    if (batchNoHeaderListContainer) batchNoHeaderListContainer.style.display = 'none';
                    if (btnToggleNoHeaderList) btnToggleNoHeaderList.textContent = 'Ver lista';
                } else {
                    if (batchNoHeaderWarning) batchNoHeaderWarning.style.display = 'none';
                }

                if (btnToggleNoHeaderList) {
                    btnToggleNoHeaderList.onclick = (ev) => {
                        ev.preventDefault();
                        if (batchNoHeaderListContainer) {
                            const isHidden = batchNoHeaderListContainer.style.display === 'none';
                            batchNoHeaderListContainer.style.display = isHidden ? 'flex' : 'none';
                            btnToggleNoHeaderList.textContent = isHidden ? 'Ocultar lista' : 'Ver lista';
                        }
                    };
                }

                if (btnCopyNoHeaderIds) {
                    btnCopyNoHeaderIds.onclick = (ev) => {
                        ev.preventDefault();
                        if (batchNoHeaderIdsTextarea) {
                            navigator.clipboard.writeText(batchNoHeaderIdsTextarea.value).then(() => {
                                showToast('Copiado', 'Lista de IDs copiada al portapapeles.', 'info');
                            }).catch(err => {
                                showToast('Error', 'No se pudo copiar el texto.', 'error');
                            });
                        }
                    };
                }
            } else {
                batchInfoContainer.style.display = 'none';
            }
        }

        if (reprocessContainer) {
            if (showReprocessOptions) {
                reprocessContainer.style.display = 'flex';
                selectTopicType.value = '';
                chkReconfirm.checked = false;
                warningBox.style.display = 'none';
                if (containerCustomTopic) containerCustomTopic.style.display = 'none';
                if (inputCustomTopic) inputCustomTopic.value = '';

                if (headerTypeDisplay && headerTypeVal) {
                    if (headerType) {
                        headerTypeDisplay.style.display = 'block';
                        headerTypeVal.textContent = headerType;
                    } else {
                        headerTypeDisplay.style.display = 'none';
                    }
                }

                if (inputHeaderType) {
                    inputHeaderType.value = headerType || '';
                }
                const validateReprocessSelection = () => {
                    const headerVal = inputHeaderType ? inputHeaderType.value.trim() : '';

                    if (batchInfo && batchInfo.sendCount === 0 && !headerVal) {
                        btnAction.disabled = true;
                        btnAction.style.opacity = '0.5';
                        btnAction.style.pointerEvents = 'none';
                        return;
                    }

                    const selectedVal = selectTopicType.value;

                    // Si el campo header type está vacío, deshabilitar botón
                    if (!headerVal) {
                        btnAction.disabled = true;
                        btnAction.style.opacity = '0.5';
                        btnAction.style.pointerEvents = 'none';
                        return;
                    }

                    if (selectedVal) {
                        let actualVal = selectedVal;
                        if (selectedVal === 'custom') {
                            if (containerCustomTopic) containerCustomTopic.style.display = 'flex';
                            actualVal = inputCustomTopic ? inputCustomTopic.value.trim() : '';
                            if (!actualVal) {
                                warningBox.style.display = 'none';
                                btnAction.disabled = true;
                                btnAction.style.opacity = '0.5';
                                btnAction.style.pointerEvents = 'none';
                                return;
                            }
                        } else {
                            if (containerCustomTopic) containerCustomTopic.style.display = 'none';
                        }

                        warningBox.style.display = 'flex';
                        if (originalTopicName) {
                            const newTopicName = originalTopicName.replace(/\b(read|create|update|delete)\b/gi, actualVal);
                            warningText.innerHTML = `El mensaje será redireccionado de <strong>${originalTopicName}</strong> a <strong style="color: var(--success);">${newTopicName}</strong>.`;
                        } else {
                            warningText.innerHTML = `Los mensajes serán redireccionados a los nuevos tópicos de tipo <strong style="color: var(--success);">${actualVal.toUpperCase()}</strong>.`;
                        }

                        if (chkReconfirm.checked) {
                            btnAction.disabled = false;
                            btnAction.style.opacity = '1';
                            btnAction.style.pointerEvents = 'auto';
                        } else {
                            btnAction.disabled = true;
                            btnAction.style.opacity = '0.5';
                            btnAction.style.pointerEvents = 'none';
                        }
                    } else {
                        if (containerCustomTopic) containerCustomTopic.style.display = 'none';
                        warningBox.style.display = 'none';
                        btnAction.disabled = false;
                        btnAction.style.opacity = '1';
                        btnAction.style.pointerEvents = 'auto';
                    }
                };

                selectTopicType.onchange = validateReprocessSelection;
                chkReconfirm.onchange = validateReprocessSelection;
                if (inputHeaderType) {
                    inputHeaderType.oninput = validateReprocessSelection;
                }
                if (inputCustomTopic) {
                    inputCustomTopic.oninput = validateReprocessSelection;
                }
                validateReprocessSelection();
            } else {
                reprocessContainer.style.display = 'none';
                if (batchInfo && batchInfo.sendCount === 0) {
                    btnAction.disabled = true;
                    btnAction.style.opacity = '0.5';
                    btnAction.style.pointerEvents = 'none';
                } else {
                    btnAction.disabled = false;
                    btnAction.style.opacity = '1';
                    btnAction.style.pointerEvents = 'auto';
                }
            }
        } else {
            if (batchInfo && batchInfo.sendCount === 0) {
                btnAction.disabled = true;
                btnAction.style.opacity = '0.5';
                btnAction.style.pointerEvents = 'none';
            } else {
                btnAction.disabled = false;
                btnAction.style.opacity = '1';
                btnAction.style.pointerEvents = 'auto';
            }
        }

        if (type === 'danger') {
            btnAction.classList.add('btn-danger');
            btnAction.textContent = actionText || 'Eliminar';
            iconBg.style.backgroundColor = 'rgba(239, 68, 68, 0.1)';
            iconBg.style.color = 'var(--danger)';
            icon.setAttribute('data-lucide', 'alert-triangle');
        } else if (type === 'warning') {
            btnAction.classList.add('btn-primary');
            btnAction.textContent = actionText || 'Proceder';
            iconBg.style.backgroundColor = 'rgba(245, 158, 11, 0.1)';
            iconBg.style.color = 'var(--warning)';
            icon.setAttribute('data-lucide', 'alert-circle');
        } else {
            btnAction.classList.add('btn-primary');
            btnAction.textContent = actionText || 'Confirmar';
            iconBg.style.backgroundColor = 'rgba(59, 130, 246, 0.1)';
            iconBg.style.color = 'var(--primary)';
            icon.setAttribute('data-lucide', 'help-circle');
        }

        lucide.createIcons();

        modal.style.display = 'flex';
        setTimeout(() => {
            modal.style.opacity = '1';
            box.style.transform = 'scale(1)';
        }, 10);

        function cleanup(result) {
            modal.style.opacity = '0';
            box.style.transform = 'scale(0.92)';
            if (modalHideTimeoutId) clearTimeout(modalHideTimeoutId);
            modalHideTimeoutId = setTimeout(() => {
                modal.style.display = 'none';
                modalHideTimeoutId = null;
            }, 250);

            btnAction.onclick = null;
            btnCancel.onclick = null;
            if (btnCancelExtra) btnCancelExtra.onclick = null;
            if (selectTopicType) selectTopicType.onchange = null;
            if (chkReconfirm) chkReconfirm.onchange = null;
            if (inputHeaderType) inputHeaderType.oninput = null;
            if (inputCustomTopic) inputCustomTopic.oninput = null;

            if (btnToggleNoHeaderList) btnToggleNoHeaderList.onclick = null;
            if (btnCopyNoHeaderIds) btnCopyNoHeaderIds.onclick = null;

            currentModalCleanup = null;
            resolve(result);
        }

        currentModalCleanup = cleanup;

        btnAction.onclick = async () => {
            let selectActionsVal = selectTopicType ? selectTopicType.value : '';
            const customHeaderTypeVal = inputHeaderType ? inputHeaderType.value.trim() : '';

            if (showReprocessOptions) {
                if (!customHeaderTypeVal) {
                    showToast('Validación', 'El campo cabecera (TypeId) no puede estar vacío.', 'warning');
                    return;
                }
                if (selectActionsVal === 'custom') {
                    const customTopicVal = inputCustomTopic ? inputCustomTopic.value.trim() : '';
                    if (!customTopicVal) {
                        showToast('Validación', 'El nombre de operación custom no puede estar vacío.', 'warning');
                        return;
                    }
                    selectActionsVal = customTopicVal;
                }
                try {
                    const checkRes = await fetch(`${API_BASE}/dlt/check-header?headerType=${encodeURIComponent(customHeaderTypeVal)}`);
                    const checkJson = await checkRes.json();
                    if (checkJson.success && !checkJson.data) {
                        const doubleConfirm = confirm(`La cabecera "${customHeaderTypeVal}" no existe en el registro de topics o no ha sido procesada aún.\n¿Estás seguro de que deseas enviar esta cabecera?`);
                        if (!doubleConfirm) return;
                    }
                } catch (err) {
                    console.error("Error al validar existencia de la cabecera:", err);
                }
            }

            cleanup(showInput ? (inputEl ? inputEl.value : '') : (showReprocessOptions ? { confirmed: true, targetTopicType: selectActionsVal, customHeaderType: customHeaderTypeVal } : true));
        };
        btnCancel.onclick = () => cleanup(false);
        if (btnCancelExtra) {
            btnCancelExtra.onclick = () => cleanup('cancel');
        }
    });
}

// Global Event Control listeners
function initControlListeners() {
    const resetFilterModeToInclude = (field) => {
        const btn = document.getElementById(`btn-mode-dlt-${field}`);
        if (btn) {
            btn.textContent = 'INC';
            btn.classList.remove('mode-exclude');
            btn.classList.add('mode-include');
        }
        if (field === 'ms') dltFilterMsMode = 'INCLUDE';
        else if (field === 'topic') dltFilterTopicMode = 'INCLUDE';
        else if (field === 'status') dltFilterStatusMode = 'INCLUDE';
        else if (field === 'type') dltFilterTypeMode = 'INCLUDE';
    };

    // Sidebar toggle collapsible
    document.getElementById('btn-toggle-sidebar').addEventListener('click', () => {
        document.body.classList.toggle('sidebar-collapsed');
        const isCollapsed = document.body.classList.contains('sidebar-collapsed');
        localStorage.setItem('sidebar-collapsed', isCollapsed ? 'true' : 'false');
    });

    // Force refresh
    const btnForce = document.getElementById('btn-force-refresh');
    if (btnForce) {
        btnForce.addEventListener('click', () => {
            btnForce.style.transform = 'rotate(360deg)';
            btnForce.style.transition = 'transform 0.5s ease';
            loadAllData().then(() => {
                setTimeout(() => {
                    btnForce.style.transform = 'none';
                    btnForce.style.transition = 'none';
                }, 500);
            });
        });
    }

    // Global reset
    document.getElementById('btn-global-reset').addEventListener('click', async () => {
        const confirmed = await showConfirmModal(
            'Reiniciar Base de Datos',
            '¿Estás seguro de que deseas reiniciar todas las métricas de microservicios y eliminar todos los errores DLT de la base de datos? Esta acción es irreversible.',
            'danger'
        );

        if (confirmed) {
            fetch(`${API_BASE}/reset`, { method: 'DELETE' })
                .then(res => res.json())
                .then(data => {
                    showToast('Métricas Reiniciadas', 'Todas las métricas y errores han sido eliminados.', 'success');
                    actionLogs = [];
                    logAction('Métricas y DLTs reseteadas globalmente (Consola limpia).');
                    lastTotalReceived = null;
                    expandedDltIds.clear();
                    selectedDltIds.clear();
                    dltItemsCache.clear();
                    clearLevelRunsLocalStorage();
                    loadAllData();
                })
                .catch(err => {
                    showToast('Error', 'No se pudieron reiniciar las métricas.', 'error');
                });
        }
    });

    // Topics search
    document.getElementById('input-search-topics').addEventListener('input', debounce(() => {
        topicsCurrentPage = 1;
        renderTopicsTable();
    }, 300));

    // Bind topics table sorting
    const topicsHeaders = document.querySelectorAll('#view-topics th.sortable');
    topicsHeaders.forEach(th => {
        th.addEventListener('click', () => {
            const key = th.getAttribute('data-sort-key');
            if (topicsSortKey === key) {
                topicsSortDir = topicsSortDir === 'asc' ? 'desc' : 'asc';
            } else {
                topicsSortKey = key;
                topicsSortDir = 'asc';
            }
            renderTopicsTable();
        });
    });

    // DLT Filters and Search
    document.getElementById('input-search-dlt').addEventListener('input', debounce((e) => {
        dltFilterSearch = e.target.value.trim();
        dltCurrentPage = 1;
        fetchDltList(true, true, false);
    }, 300));
    document.getElementById('select-filter-dlt-ms').addEventListener('change', (e) => {
        dltFilterMs = e.target.value;
        if (dltFilterMs === '') {
            resetFilterModeToInclude('ms');
        }
        dltFilterTopic = '';
        dltFilterType = '';
        dltCurrentPage = 1;
        fetchDltList(true, true, false);
    });
    document.getElementById('select-filter-dlt-topic').addEventListener('change', (e) => {
        dltFilterTopic = e.target.value;
        if (dltFilterTopic === '') {
            resetFilterModeToInclude('topic');
        }
        dltFilterType = '';
        dltCurrentPage = 1;
        fetchDltList(true, true, false);
    });
    document.getElementById('select-filter-dlt-status').addEventListener('change', (e) => {
        dltFilterStatus = e.target.value;
        if (dltFilterStatus === '') {
            resetFilterModeToInclude('status');
        }
        dltCurrentPage = 1;
        fetchDltList(true, true, false);
    });
    document.getElementById('select-filter-dlt-type').addEventListener('change', (e) => {
        dltFilterType = e.target.value;
        if (dltFilterType === '') {
            resetFilterModeToInclude('type');
        }
        dltCurrentPage = 1;
        fetchDltList(true, true, false);
    });

    // Toggle filter modes
    ['ms', 'topic', 'status', 'type'].forEach(field => {
        const btn = document.getElementById(`btn-mode-dlt-${field}`);
        if (btn) {
            btn.addEventListener('click', () => {
                const currentMode = btn.textContent === 'INC' ? 'INCLUDE' : 'EXCLUDE';
                const newMode = currentMode === 'INCLUDE' ? 'EXCLUDE' : 'INCLUDE';

                // Update button styles and text
                btn.textContent = newMode === 'INCLUDE' ? 'INC' : 'EXC';
                if (newMode === 'INCLUDE') {
                    btn.classList.remove('mode-exclude');
                    btn.classList.add('mode-include');
                } else {
                    btn.classList.remove('mode-include');
                    btn.classList.add('mode-exclude');
                }

                // Update state variable
                if (field === 'ms') dltFilterMsMode = newMode;
                else if (field === 'topic') dltFilterTopicMode = newMode;
                else if (field === 'status') dltFilterStatusMode = newMode;
                else if (field === 'type') dltFilterTypeMode = newMode;

                // Refresh list
                dltCurrentPage = 1;
                fetchDltList(true, true, false);
            });
        }
    });

    // Reset DLT filters button
    const btnResetDlt = document.getElementById('btn-reset-dlt-filters');
    if (btnResetDlt) {
        btnResetDlt.addEventListener('click', () => {
            dltFilterSearch = '';
            dltFilterMs = '';
            dltFilterTopic = '';
            dltFilterStatus = '';
            dltFilterType = '';
            dltFilterMsMode = 'INCLUDE';
            dltFilterTopicMode = 'INCLUDE';
            dltFilterStatusMode = 'INCLUDE';
            dltFilterTypeMode = 'INCLUDE';

            const searchInput = document.getElementById('input-search-dlt');
            if (searchInput) searchInput.value = '';

            ['ms', 'topic', 'status', 'type'].forEach(field => {
                const select = document.getElementById(`select-filter-dlt-${field}`);
                if (select) select.value = '';

                const btn = document.getElementById(`btn-mode-dlt-${field}`);
                if (btn) {
                    btn.textContent = 'INC';
                    btn.className = 'btn-filter-mode mode-include';
                }
            });

            dltCurrentPage = 1;
            fetchDltList(true, true, false);
        });
    }

    // Reset Topics filters button
    const btnResetTopics = document.getElementById('btn-reset-topics-filters');
    if (btnResetTopics) {
        btnResetTopics.addEventListener('click', () => {
            const searchInput = document.getElementById('input-search-topics');
            if (searchInput) {
                searchInput.value = '';
                const event = new Event('input', { bubbles: true });
                searchInput.dispatchEvent(event);
            }
        });
    }

    // Reload DLT table manually
    const btnReloadDlt = document.getElementById('btn-reload-dlt-table');
    if (btnReloadDlt) {
        btnReloadDlt.addEventListener('click', () => {
            const icon = btnReloadDlt.querySelector('i');
            if (icon) {
                icon.style.transform = 'rotate(360deg)';
                icon.style.transition = 'transform 0.5s ease';
            }
            fetchDltList(true, true, false).then(() => {
                if (icon) {
                    setTimeout(() => {
                        icon.style.transform = 'none';
                        icon.style.transition = 'none';
                    }, 500);
                }
            });
        });
    }

    // Select all checkbox in DLT Table
    document.getElementById('chk-select-all').addEventListener('change', (e) => {
        const checked = e.target.checked;
        const checkboxes = document.querySelectorAll('.tbody-chk-dlt');
        checkboxes.forEach(chk => {
            chk.checked = checked;
            const id = parseInt(chk.getAttribute('data-id'));
            if (checked) {
                selectedDltIds.add(id);
            } else {
                selectedDltIds.delete(id);
            }
        });
        updateDltBulkBar();
    });

    // Reprocess Selected DLTs
    document.getElementById('btn-reprocess-selected').addEventListener('click', async (e) => {
        const ids = Array.from(selectedDltIds);
        if (ids.length === 0) return;

        // Recuperar los ítems seleccionados desde el cache
        const selectedItems = ids.map(id => dltItemsCache.get(id)).filter(Boolean);

        // Agrupar con y sin cabecera
        const itemsWithHeader = selectedItems.filter(item => item.originalTypeHeaderId && item.originalTypeHeaderId.trim() !== "");
        const itemsWithoutHeader = selectedItems.filter(item => !item.originalTypeHeaderId || !item.originalTypeHeaderId.trim());

        const uniqueTopics = Array.from(new Set(selectedItems.map(item => item.topic)));
        let confirmed = null;

        if (uniqueTopics.length === 1) {
            const topicName = uniqueTopics[0];
            const commonHeader = itemsWithHeader.length > 0 ? itemsWithHeader[0].originalTypeHeaderId : '';

            confirmed = await showConfirmModal(
                'Reprocesar Seleccionados',
                `¿Estás seguro de que deseas reprogramar el reprocesamiento de los <strong>${ids.length}</strong> errores DLT seleccionados para el tópico <strong>${topicName}</strong>?<br/>Podrás cambiar el tópico por el sufijo que corresponda e ingresar la cabecera única.`,
                'warning',
                null, null, false, 'Escriba aquí...', '', null, true, topicName, commonHeader,
                { sendCount: itemsWithHeader.length, noHeaderIds: itemsWithoutHeader.map(i => i.dltId) }
            );
        } else {
            // Múltiples Tópicos: No se permiten opciones de reprocesamiento (showReprocessOptions = false)
            confirmed = await showConfirmModal(
                'Reprocesar Seleccionados',
                `¿Estás seguro de que deseas reprogramar el reprocesamiento de los <strong>${ids.length}</strong> errores DLT seleccionados de <strong>${uniqueTopics.length}</strong> tópicos diferentes?<br/>Los mensajes se enviarán usando sus cabeceras correspondientes.`,
                'warning',
                null, null, false, 'Escriba aquí...', '', null, false, null, null,
                { sendCount: itemsWithHeader.length, noHeaderIds: itemsWithoutHeader.map(i => i.dltId) }
            );
        }

        if (confirmed) {
            const targetIds = (confirmed.customHeaderType && confirmed.customHeaderType.trim() !== "")
                ? selectedItems.map(item => item.dltId)
                : itemsWithHeader.map(item => item.dltId);

            reprocessBatch({
                type: 'IDS',
                ids: targetIds,
                targetTopicType: confirmed.targetTopicType || null,
                customHeaderType: confirmed.customHeaderType || null
            }, e.currentTarget);
        }
    });

    // Export selected as JSON
    document.getElementById('btn-export-json').addEventListener('click', (e) => {
        const ids = Array.from(selectedDltIds);
        if (ids.length === 0) return;

        const btn = e.currentTarget;
        toggleButtonLoading(btn, true, 'Exportando JSON...');
        performExport(async () => {
            const response = await fetch(`${API_BASE}/dlt/status/batch`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(ids)
            });
            if (!response.ok) throw new Error('Status batch API error');
            const res = await response.json();
            const selectedItems = res.data?.items || [];

            downloadFile(JSON.stringify(selectedItems, null, 4), 'dlt_errors_export.json', 'application/json');
            showToast('Exportación Exitosa', `Se exportaron ${ids.length} errores DLT a JSON.`, 'success');
            logAction(`Exportados ${ids.length} errores DLT a archivo JSON.`);
        }, 'JSON').catch(error => {
            console.error('Failed to export selected JSON:', error);
            showToast('Error de Exportación', 'No se pudieron recuperar los detalles para la exportación.', 'error');
        }).finally(() => {
            toggleButtonLoading(btn, false);
        });
    });

    // Export selected as CSV
    document.getElementById('btn-export-csv').addEventListener('click', (e) => {
        const ids = Array.from(selectedDltIds);
        if (ids.length === 0) return;

        const btn = e.currentTarget;
        toggleButtonLoading(btn, true, 'Exportando CSV...');
        performExport(async () => {
            const response = await fetch(`${API_BASE}/dlt/status/batch`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(ids)
            });
            if (!response.ok) throw new Error('Status batch API error');
            const res = await response.json();
            const selectedItems = res.data?.items || [];

            let csvContent = 'ID,Microservicio,Topic,ControlSenseID,ErrorType,ErrorMessage,ReprocessCount,ReprocessedSuccessfully,LastReprocessResult,OriginalValue\n';
            selectedItems.forEach(item => {
                const row = [
                    item.dltId,
                    `"${(item.microservice || '').replace(/"/g, '""')}"`,
                    `"${item.topic.replace(/"/g, '""')}"`,
                    `"${(item.controlSenseId || '').replace(/"/g, '""')}"`,
                    `"${item.errorType.replace(/"/g, '""')}"`,
                    `"${item.errorMessage.replace(/[\n\r]/g, ' ').replace(/"/g, '""')}"`,
                    item.reprocessCount,
                    item.reprocessedSuccessfully,
                    `"${(item.lastReprocessResult || '').replace(/"/g, '""')}"`,
                    `"${(item.originalValue || '').replace(/[\n\r]/g, ' ').replace(/"/g, '""')}"`
                ];
                csvContent += row.join(',') + '\n';
            });

            downloadFile(csvContent, 'dlt_errors_export.csv', 'text/csv;charset=utf-8;');
            showToast('Exportación Exitosa', `Se exportaron ${ids.length} errores DLT a CSV.`, 'success');
            logAction(`Exportados ${ids.length} errores DLT a archivo CSV.`);
        }, 'CSV').catch(error => {
            console.error('Failed to export selected CSV:', error);
            showToast('Error de Exportación', 'No se pudieron recuperar los detalles para la exportación.', 'error');
        }).finally(() => {
            toggleButtonLoading(btn, false);
        });
    });

    // Reprocess All DLTs (Filtered Batch Reprocess)
    document.getElementById('btn-reprocess-all').addEventListener('click', async (e) => {
        const btn = e.currentTarget;
        toggleButtonLoading(btn, true, 'Analizando...');

        try {
            const searchQuery = document.getElementById('input-search-dlt')?.value.trim() || '';
            const msFilter = document.getElementById('select-filter-dlt-ms')?.value || '';
            const topicFilter = document.getElementById('select-filter-dlt-topic')?.value || '';
            const statusFilter = document.getElementById('select-filter-dlt-status')?.value || '';
            const typeFilter = document.getElementById('select-filter-dlt-type')?.value || '';

            const params = new URLSearchParams({
                page: 0,
                size: 1000000,
                microservice: msFilter,
                microserviceMode: dltFilterMsMode,
                topic: topicFilter,
                topicMode: dltFilterTopicMode,
                status: statusFilter,
                statusMode: dltFilterStatusMode,
                errorType: typeFilter,
                errorTypeMode: dltFilterTypeMode,
                search: searchQuery,
                loadFilters: false,
                loadDistinct: false
            });

            const response = await fetch(`${API_BASE}/dlt/list?${params.toString()}`);
            if (!response.ok) throw new Error('API list query error');
            const json = await response.json();
            const allItems = json.data?.items || [];

            // Filtrar solo los no exitosos
            const nonSuccessfulItems = allItems.filter(item => !item.reprocessedSuccessfully);

            if (nonSuccessfulItems.length === 0) {
                showToast('Información', 'No hay errores DLT no exitosos para reprocesar.', 'info');
                toggleButtonLoading(btn, false);
                return;
            }

            // Agrupar con y sin cabecera
            const itemsWithHeader = nonSuccessfulItems.filter(item => item.originalTypeHeaderId && item.originalTypeHeaderId.trim() !== "");
            const itemsWithoutHeader = nonSuccessfulItems.filter(item => !item.originalTypeHeaderId || !item.originalTypeHeaderId.trim());

            const uniqueTopics = Array.from(new Set(nonSuccessfulItems.map(item => item.topic)));
            let confirmed = null;

            if (uniqueTopics.length === 1) {
                // Caso Tópico Único: Todos pertenecen al mismo tópico
                const topicName = uniqueTopics[0];
                const commonHeader = itemsWithHeader.length > 0 ? itemsWithHeader[0].originalTypeHeaderId : '';

                confirmed = await showConfirmModal(
                    'Reprocesar Tópico Único',
                    `¿Estás seguro de que deseas reprogramar el reprocesamiento de los errores DLT no exitosos para el tópico <strong>${topicName}</strong>?<br/>Podrás cambiar el tópico por el sufijo que corresponda e ingresar la cabecera única.`,
                    'warning',
                    null, null, false, 'Escriba aquí...', '', null, true, topicName, commonHeader,
                    { sendCount: itemsWithHeader.length, noHeaderIds: itemsWithoutHeader.map(i => i.dltId) }
                );
            } else {
                // Caso Múltiples Tópicos
                confirmed = await showConfirmModal(
                    'Reprocesar Múltiples Tópicos',
                    `¿Estás seguro de que deseas reprogramar el reprocesamiento de los errores DLT no exitosos de <strong>${uniqueTopics.length}</strong> tópicos diferentes?<br/>Los mensajes se enviarán a sus respectivos tópicos de origen usando sus cabeceras correspondientes de manera interna.`,
                    'warning',
                    null, null, false, 'Escriba aquí...', '', null, false, null, null,
                    { sendCount: itemsWithHeader.length, noHeaderIds: itemsWithoutHeader.map(i => i.dltId) }
                );
            }

            if (confirmed) {
                // Proceder a enviar los mensajes con cabecera usando el lote tipo 'IDS'
                const targetIds = (confirmed.customHeaderType && confirmed.customHeaderType.trim() !== "")
                    ? nonSuccessfulItems.map(item => item.dltId)
                    : itemsWithHeader.map(item => item.dltId);
                reprocessBatch({
                    type: 'IDS',
                    ids: targetIds,
                    targetTopicType: confirmed.targetTopicType || null,
                    customHeaderType: confirmed.customHeaderType || null
                }, btn);
            } else {
                toggleButtonLoading(btn, false);
            }

        } catch (error) {
            console.error('Error al analizar lote de errores DLT:', error);
            showToast('Error', 'No se pudieron recuperar o analizar los errores DLT.', 'error');
            toggleButtonLoading(btn, false);
        }
    });

    // Dynamic actions listener for status dropdown selector
    const selectActions = document.getElementById('select-status-actions');
    if (selectActions) {
        selectActions.addEventListener('change', (e) => {
            const action = e.target.value;
            if (!action) return;

            // Restablecer a vacío para permitir volver a accionar la misma opción consecutivamente
            selectActions.value = '';

            if (action === 'connect') {
                handleManualReconnection();
            } else if (action === 'pause') {
                pauseSSE();
            } else if (action === 'resume') {
                resumeSSE();
            } else if (action === 'terminate') {
                terminateSSE();
            } else if (action === 'disconnect') {
                disconnectSSE("Monitoreo desconectado manualmente por el usuario.");
            }
        });
    }
}

// Setup auto-refresh fallback (used only if local protocol)
function setupAutoRefresh() {
    if (refreshIntervalId) {
        clearInterval(refreshIntervalId);
        refreshIntervalId = null;
    }

    const selectEl = document.getElementById('select-refresh-rate');
    const secs = selectEl ? parseInt(selectEl.value) : 5; // Default to 5 seconds if select dropdown is not present
    if (secs > 0) {
        refreshIntervalId = setInterval(loadAllData, secs * 1000);
    }
}

// Initialize SSE connection or Polling fallback
function initRefreshMechanism() {
    const selectRefresh = document.getElementById('select-refresh-rate');

    if (window.location.protocol === 'file:') {
        setupAutoRefresh();
        if (selectRefresh) {
            selectRefresh.addEventListener('change', setupAutoRefresh);
        }
    } else {
        if (selectRefresh) {
            selectRefresh.innerHTML = '<option value="-1" selected>SSE (Tiempo Real)</option>' + selectRefresh.innerHTML;
            selectRefresh.disabled = true;
        }
        updateActivityStatus('disconnected');
    }
}

// Activity timeout tracking for flashing status
let activityTimeoutId = null;

function flashActivityStatus() {
    if (!sseSource) return;

    updateActivityStatus('processing');
    if (activityTimeoutId) clearTimeout(activityTimeoutId);
    activityTimeoutId = setTimeout(() => {
        if (sseSource) {
            updateActivityStatus('active');
        }
    }, 1500);
}

function attemptSilentReconnect() {
    if (sseSource) return; // already connected or connecting
    logAction("Intentando reconexión silenciosa en segundo plano...");
    connectSSE();
}

// SSE Connection Manager
function connectSSE() {
    inactivityPromptShownThisLaunch = false;
    // Clear any pending inactivity/connection-loss countdowns or timers
    if (sseInactivityTimeoutId) clearTimeout(sseInactivityTimeoutId);
    if (sseDisconnectCountdownTimeoutId) clearTimeout(sseDisconnectCountdownTimeoutId);
    if (sseInactivityCountdownInterval) clearInterval(sseInactivityCountdownInterval);
    if (sseConnectionLossTimeoutId) clearTimeout(sseConnectionLossTimeoutId);
    if (sseConnectionLossCountdownInterval) clearInterval(sseConnectionLossCountdownInterval);

    sseInactivityTimeoutId = null;
    sseDisconnectCountdownTimeoutId = null;
    sseInactivityCountdownInterval = null;
    sseConnectionLossTimeoutId = null;
    sseConnectionLossCountdownInterval = null;
    isShowingInactivityModal = false;
    isShowingConnectionLossModal = false;

    if (sseSource) {
        sseSource.onerror = null;
        sseSource.close();
    }

    const sseUrl = `${API_BASE}/sse`;
    sseSource = new EventSource(sseUrl);

    sseSource.onopen = () => {
        logAction("Conexión en tiempo real abierta con éxito.");
        updateActivityStatus('active');
        updateTrafficBadgeStatus('active');
        resetSseInactivityTimer();

        // Sync on reconnect: push active run duration/state to database
        if (activeLevelRun) {
            logAction("Sincronizando ejecución activa con la base de datos tras reconexión...");
            saveLevelRunToDb(activeLevelRun);
        }
    };

    sseSource.addEventListener('connect', (e) => {
        logAction("Conexión establecida con el servidor.");
        resetSseInactivityTimer();
    });

    sseSource.addEventListener('received', (e) => {
        // Omit per-message logs from terminal to prevent DOM overload
        resetSseInactivityTimer();
        flashActivityStatus();
        flashTrafficStatus();
        try {
            const data = JSON.parse(e.data);
            if (data.global) {
                globalMetricsData = data.global;
                updateRealtimeCounters();
                updateActiveLevelRunMetrics();
                throttledRenderDashboard();
            }
            if (data.topics) {
                topicsData = data.topics.topics || [];
                throttledRenderTopics();
            }
        } catch (err) {
            console.error("Error parsing received SSE data:", err);
        }
    });

    sseSource.addEventListener('success', (e) => {
        // Omit per-message logs from terminal to prevent DOM overload
        resetSseInactivityTimer();
        flashActivityStatus();
        try {
            const data = JSON.parse(e.data);
            if (data.global) {
                globalMetricsData = data.global;
                updateRealtimeCounters();
                updateActiveLevelRunMetrics();
                throttledRenderDashboard();
            }
            if (data.topics) {
                topicsData = data.topics.topics || [];
                throttledRenderTopics();
            }
        } catch (err) {
            console.error("Error parsing success SSE data:", err);
        }
    });

    sseSource.addEventListener('dlt', (e) => {
        // Omit logging individual DLT errors to the terminal to prevent DOM overload
        resetSseInactivityTimer();
        flashActivityStatus();
        try {
            const data = JSON.parse(e.data);
            if (data.global) {
                globalMetricsData = data.global;
                updateRealtimeCounters();
                updateActiveLevelRunMetrics();
                throttledRenderDashboard();
            }
            if (data.topics) {
                topicsData = data.topics.topics || [];
                throttledRenderTopics();
            }
            if (data.dltUpdated) {
                const activeTab = document.querySelector('.menu-item.active');
                const isDltTabActive = activeTab && activeTab.getAttribute('data-target') === 'view-dlt';
                if (isDltTabActive) {
                    const hasInProgress = dltData && dltData.some(dlt => dlt.lastReprocessResult === 'IN_PROGRESS');
                    if (hasInProgress) {
                        logAction("Evento DLT recibido - Actualizando consola DLT (con datos)...");
                        fetchDltList(true, false, false, true); // silent = true
                    } else {
                        logAction("Evento DLT recibido - Actualizando consola DLT (solo paginación)...");
                        fetchDltList(true, false, true); // isRealtimeUpdate = true
                    }
                } else {
                    dltDataStale = true;
                }
            }
        } catch (err) {
            console.error("Error parsing dlt SSE data:", err);
        }
    });

    sseSource.addEventListener('reprocess', (e) => {
        // Omit logging individual reprocessed events to the terminal to prevent DOM overload
        resetSseInactivityTimer();
        flashActivityStatus();
        try {
            const data = JSON.parse(e.data);
            if (data.global) {
                globalMetricsData = data.global;
                updateRealtimeCounters();
                updateActiveLevelRunMetrics();
                throttledRenderDashboard();
            }
            if (data.topics) {
                topicsData = data.topics.topics || [];
                throttledRenderTopics();
            }
            if (data.dltUpdated) {
                const activeTab = document.querySelector('.menu-item.active');
                const isDltTabActive = activeTab && activeTab.getAttribute('data-target') === 'view-dlt';
                if (isDltTabActive) {
                    const hasInProgress = dltData && dltData.some(dlt => dlt.lastReprocessResult === 'IN_PROGRESS');
                    if (hasInProgress) {
                        logAction("Evento de reproceso recibido - Actualizando consola DLT (con datos)...");
                        fetchDltList(true, false, false, true); // silent = true
                    } else {
                        logAction("Evento de reproceso recibido - Actualizando consola DLT (solo paginación)...");
                        fetchDltList(true, false, true); // isRealtimeUpdate = true
                    }
                } else {
                    dltDataStale = true;
                }
            }
        } catch (err) {
            console.error("Error parsing reprocess SSE data:", err);
        }
    });

    sseSource.addEventListener('reset', (e) => {
        logAction("Métricas del servidor reiniciadas.");
        resetSseInactivityTimer();
        flashActivityStatus();

        try {
            const data = JSON.parse(e.data);
            globalMetricsData = data.global || {
                totalMsgReceived: 0,
                totalMsgSuccessfully: 0,
                totalMsgPendingProcessing: 0,
                totalMsgDLQRemaining: 0,
                totalMsgDLQ: 0,
                totalTopicsDLQ: 0,
                overallSuccessRate: 0.0,
                microservices: []
            };
            topicsData = data.topics ? (data.topics.topics || []) : [];
            dltData = [];
            dltCurrentPage = 1;

            updateActiveLevelRunMetrics();
            renderDashboardSummary();
            renderMicroserviceHealthChecklist();
            renderMicroservicesView();
            renderTopicsTable();

            fetchDltList(true, true, false);
        } catch (err) {
            console.error("Error parsing reset SSE data:", err);
        }
    });

    sseSource.addEventListener('heartbeat', (e) => {
        // Heartbeat log silenced to not flood console
    });

    sseSource.onerror = (err) => {
        console.warn("SSE Connection lost. Handling connection loss...", err);

        // Log connection loss to terminal
        logAction("Conexión con el servidor perdida.");

        // Visual status update
        const indicator = document.querySelector('.pulse-indicator');
        const statusText = document.getElementById('txt-status-text');
        if (indicator && statusText) {
            indicator.style.backgroundColor = 'var(--danger)';
            indicator.style.boxShadow = '0 0 10px var(--danger)';
            indicator.style.animation = 'pulse-glow-danger 1s infinite';
            statusText.textContent = 'CONEXIÓN PERDIDA';
            statusText.style.color = 'var(--danger)';
        }

        // Close current SSE connection
        if (sseSource) {
            sseSource.close();
            sseSource = null;
        }

        // Clear existing inactivity timers
        if (sseInactivityTimeoutId) {
            clearTimeout(sseInactivityTimeoutId);
            sseInactivityTimeoutId = null;
        }

        if (document.visibilityState === 'hidden') {
            logAction("Conexión perdida en segundo plano. Intentando reconexión silenciosa en 5 segundos...");
            if (silentReconnectTimeoutId) clearTimeout(silentReconnectTimeoutId);
            silentReconnectTimeoutId = setTimeout(() => {
                attemptSilentReconnect();
            }, 5000);
            return;
        }

        // Trigger connection loss prompt
        isShowingConnectionLossModal = true;
        let secondsLeft = 60;
        const getMessageText = (sec) =>
            `Se ha perdido la conexión con el servidor. ¿Deseas intentar restablecer la conexión o desconectarte? Se desconectará permanentemente en ${sec} segundos si no prosigues.`;

        // Start interval for countdown
        sseConnectionLossCountdownInterval = setInterval(() => {
            secondsLeft--;
            const messageEl = document.getElementById('confirm-modal-message');
            if (messageEl) {
                messageEl.textContent = getMessageText(secondsLeft);
            }
            if (secondsLeft <= 0) {
                clearInterval(sseConnectionLossCountdownInterval);
                sseConnectionLossCountdownInterval = null;
            }
        }, 1000);

        // Start timeout for auto-disconnect
        sseConnectionLossTimeoutId = setTimeout(() => {
            if (sseConnectionLossCountdownInterval) {
                clearInterval(sseConnectionLossCountdownInterval);
                sseConnectionLossCountdownInterval = null;
            }
            hideConfirmModalProgrammatically(false, ['Conexión Perdida']);
            disconnectSSE("Monitoreo finalizado. SSE desconectado tras pérdida de conexión con el servidor (timeout de 1 minuto).");
        }, 60000);

        showConfirmModal(
            'Conexión Perdida',
            getMessageText(secondsLeft),
            'warning',
            'Proseguir', // resolve as true to attempt reconnect
            'Desconectar'
        ).then((confirmed) => {
            // Clear interval and timeout
            if (sseConnectionLossCountdownInterval) {
                clearInterval(sseConnectionLossCountdownInterval);
                sseConnectionLossCountdownInterval = null;
            }
            if (sseConnectionLossTimeoutId) {
                clearTimeout(sseConnectionLossTimeoutId);
                sseConnectionLossTimeoutId = null;
            }
            isShowingConnectionLossModal = false;

            if (confirmed) {
                logAction("Intentando restablecer la conexión en tiempo real con el servidor.");
                connectSSE();
                loadAllData();
            } else {
                disconnectSSE("Monitoreo finalizado. Conexión cancelada por el usuario tras pérdida de enlace.");
            }
        });
    };
}

function flashTrafficStatus() {
    if (!sseSource) return;

    updateTrafficBadgeStatus('processing');
    if (trafficActivityTimeoutId) clearTimeout(trafficActivityTimeoutId);
    trafficActivityTimeoutId = setTimeout(() => {
        if (sseSource) {
            updateTrafficBadgeStatus('active');
        }
    }, 1500);
}

function updateTrafficBadgeStatus(state) {
    const trafficBadge = document.getElementById('lbl-traffic-badge');
    if (!trafficBadge) return;

    if (state === 'processing') {
        trafficBadge.textContent = 'PROCESANDO';
        trafficBadge.style.backgroundColor = 'rgba(245, 158, 11, 0.1)';
        trafficBadge.style.color = 'var(--warning)';
        trafficBadge.style.borderColor = 'rgba(245, 158, 11, 0.2)';
    } else if (state === 'finished') {
        trafficBadge.textContent = 'INACTIVO / COMPLETADO';
        trafficBadge.style.backgroundColor = 'rgba(59, 130, 246, 0.1)';
        trafficBadge.style.color = 'var(--primary)';
        trafficBadge.style.borderColor = 'rgba(59, 130, 246, 0.2)';
    } else if (state === 'disconnected') {
        trafficBadge.textContent = 'DESCONECTADO';
        trafficBadge.style.backgroundColor = 'rgba(148, 163, 184, 0.1)';
        trafficBadge.style.color = 'var(--text-muted)';
        trafficBadge.style.borderColor = 'rgba(148, 163, 184, 0.2)';
    } else { // active / idle
        trafficBadge.textContent = 'MONITOREANDO';
        trafficBadge.style.backgroundColor = 'rgba(16, 185, 129, 0.1)';
        trafficBadge.style.color = 'var(--success)';
        trafficBadge.style.borderColor = 'rgba(16, 185, 129, 0.2)';
    }
}

function pauseSSE(logMessage = "Monitoreo pausado por el usuario.") {
    logAction(logMessage);

    if (sseSource) {
        sseSource.onerror = null;
        sseSource.close();
        sseSource = null;
    }

    if (activeLevelRun) {
        activeLevelRun.status = 'PAUSADO';
        activeLevelRun.pausedTime = new Date().toISOString();
        activeLevelRun.lastUpdated = new Date().toISOString();
        localStorage.setItem('levelRuns', JSON.stringify(levelRuns));
        saveLevelRunToDb(activeLevelRun);
        updateLiveInfoPanel();
        renderLevelSummaryTable();
    }

    // Clear SSE inactivity timers
    if (sseInactivityTimeoutId) {
        clearTimeout(sseInactivityTimeoutId);
        sseInactivityTimeoutId = null;
    }
    if (sseDisconnectCountdownTimeoutId) {
        clearTimeout(sseDisconnectCountdownTimeoutId);
        sseDisconnectCountdownTimeoutId = null;
    }
    if (sseInactivityCountdownInterval) {
        clearInterval(sseInactivityCountdownInterval);
        sseInactivityCountdownInterval = null;
    }

    updateActivityStatus('paused');
}

function resumeSSE() {
    logAction("Monitoreo reanudado por el usuario.");

    if (activeLevelRun) {
        activeLevelRun.status = 'PROCESANDO';
        activeLevelRun.pausedTime = null;
        activeLevelRun.lastUpdated = new Date().toISOString();
        localStorage.setItem('levelRuns', JSON.stringify(levelRuns));
        saveLevelRunToDb(activeLevelRun);
        updateLiveInfoPanel();
        renderLevelSummaryTable();
    }

    connectSSE();
}

function terminateSSE() {
    logAction("Monitoreo terminado correctamente por el usuario.");
    if (activeLevelRun) {
        stopActiveLevelRun('COMPLETADO');
    }
    disconnectSSE();
}

// Update option list for status dropdown actions without re-rendering if options are already correct
function updateStatusActionsOptions(actionSet) {
    if (currentActionsState === actionSet) {
        return; // Don't modify the select element if the state hasn't changed
    }
    currentActionsState = actionSet;
    const selectActions = document.getElementById('select-status-actions');
    if (!selectActions) return;

    let html = '<option value="" disabled selected>Acciones</option>';
    if (actionSet === 'running') {
        html += '<option value="pause">Pausar</option><option value="terminate">Terminar</option><option value="disconnect">Desconectar</option>';
    } else if (actionSet === 'paused') {
        html += '<option value="resume">Reanudar</option><option value="terminate">Terminar</option><option value="disconnect">Desconectar</option>';
    } else if (actionSet === 'stopped') {
        html += '<option value="connect">Conectar</option>';
    }
    selectActions.innerHTML = html;
}

// Dynamic activity status bar management
function updateActivityStatus(state) {
    const indicator = document.querySelector('.pulse-indicator');
    const statusText = document.getElementById('txt-status-text');
    const selectRefresh = document.getElementById('select-refresh-rate');

    if (state === 'processing') {
        if (indicator) {
            indicator.style.backgroundColor = 'var(--warning)';
            indicator.style.boxShadow = '0 0 10px var(--warning)';
            indicator.style.animation = 'pulse-glow-warning 1s infinite';
        }
        if (statusText) {
            statusText.textContent = 'PROCESANDO';
            statusText.style.color = 'var(--warning)';
        }
        updateStatusActionsOptions('running');
    } else if (state === 'paused') {
        if (indicator) {
            indicator.style.backgroundColor = 'var(--warning)';
            indicator.style.boxShadow = '0 0 10px var(--warning)';
            indicator.style.animation = 'pulse-glow-warning 1s infinite';
        }
        if (statusText) {
            statusText.textContent = 'PAUSADO';
            statusText.style.color = 'var(--warning)';
        }
        updateStatusActionsOptions('paused');
        updateTrafficBadgeStatus('disconnected');
    } else if (state === 'finished') {
        if (indicator) {
            indicator.style.backgroundColor = 'var(--primary)';
            indicator.style.boxShadow = '0 0 8px var(--primary)';
            indicator.style.animation = 'none';
        }
        if (statusText) {
            statusText.textContent = 'COMPLETADO';
            statusText.style.color = 'var(--primary)';
        }
        updateStatusActionsOptions('stopped');
        if (selectRefresh) {
            selectRefresh.disabled = false;
        }
        updateTrafficBadgeStatus('finished');
    } else if (state === 'disconnected') {
        if (indicator) {
            indicator.style.backgroundColor = 'var(--text-muted)';
            indicator.style.boxShadow = 'none';
            indicator.style.animation = 'none';
        }
        if (statusText) {
            statusText.textContent = 'DESCONECTADO';
            statusText.style.color = 'var(--text-muted)';
        }
        updateStatusActionsOptions('stopped');
        if (selectRefresh) {
            selectRefresh.disabled = false;
        }
        updateTrafficBadgeStatus('disconnected');
    } else { // active / idle
        if (indicator) {
            indicator.style.backgroundColor = 'var(--success)';
            indicator.style.boxShadow = '0 0 8px var(--success)';
            indicator.style.animation = 'pulse-glow 2s infinite';
        }
        if (statusText) {
            statusText.textContent = 'CONECTADO';
            statusText.style.color = 'var(--success)';
        }
        updateStatusActionsOptions('running');
        if (selectRefresh && window.location.protocol !== 'file:') {
            selectRefresh.disabled = true;
        }
    }
}

// Log actions to the terminal widget
function logAction(message) {
    const now = new Date();
    const timeStr = now.toTimeString().split(' ')[0];
    actionLogs.unshift({ timestamp: timeStr, message });
    if (actionLogs.length > 100) actionLogs.pop();
    throttledRenderTerminalLogs();
}

function renderTerminalLogs() {
    const container = document.getElementById('container-terminal-logs');
    if (!container) return;

    let htmlContent = '';
    actionLogs.forEach(log => {
        htmlContent += `
            <div class="terminal-line">
                <span class="timestamp">[${log.timestamp}]</span>${escapeHtml(log.message)}
            </div>
        `;
    });
    container.innerHTML = htmlContent;
}

const throttledRenderTerminalLogs = throttle(renderTerminalLogs, 1000);

// Granular Fetch Functions
async function fetchGlobalMetrics() {
    if (globalMetricsAbortController) {
        globalMetricsAbortController.abort();
    }
    globalMetricsAbortController = new AbortController();
    try {
        const response = await fetch(`${API_BASE}/global`, { signal: globalMetricsAbortController.signal });
        if (!response.ok) throw new Error('Global API error');
        globalMetricsData = await response.json();

        // Update UI panels related to global metrics
        updateHeaderTimestamp();
        updateActiveLevelRunMetrics();
        renderDashboardSummary();
        renderMicroserviceHealthChecklist();
        renderMicroservicesView();
    } catch (error) {
        if (error.name === 'AbortError') {
            return; // Quietly ignore intentionally aborted request
        }
        console.error('Failed to load global metrics data:', error);
        showToast('Error de Carga', 'No se pudieron recuperar las métricas globales.', 'error');
    }
}

async function fetchTopics() {
    if (topicsAbortController) {
        topicsAbortController.abort();
    }
    topicsAbortController = new AbortController();
    try {
        const response = await fetch(`${API_BASE}/topics`, { signal: topicsAbortController.signal });
        if (!response.ok) throw new Error('Topics API error');
        const json = await response.json();
        topicsData = json.topics || [];

        // Update UI panels related to topics
        updateHeaderTimestamp();
        renderTopicsTable();
    } catch (error) {
        if (error.name === 'AbortError') {
            return; // Quietly ignore intentionally aborted request
        }
        console.error('Failed to load topics data:', error);
        showToast('Error de Carga', 'No se pudieron recuperar los temas (topics).', 'error');
    }
}

async function fetchDltList(loadFilters = false, loadDistinct = false, isRealtimeUpdate = false, silent = false) {
    let signal = null;
    if (isRealtimeUpdate) {
        if (dltRealtimeAbortController) {
            dltRealtimeAbortController.abort();
        }
        dltRealtimeAbortController = new AbortController();
        signal = dltRealtimeAbortController.signal;
    } else {
        if (dltListAbortController) {
            dltListAbortController.abort();
        }
        dltListAbortController = new AbortController();
        signal = dltListAbortController.signal;
    }

    const tbody = document.getElementById('tbody-dlt');
    const paginatorContainer = document.getElementById('dlt-pagination');

    if (!isRealtimeUpdate && !silent) {
        if (tbody) {
            tbody.innerHTML = `
                <tr>
                    <td colspan="9" style="text-align: center; padding: 40px 0;">
                        <div style="display: flex; flex-direction: column; align-items: center; gap: 12px; color: var(--primary);">
                            <i data-lucide="loader-2" class="spin" style="width: 36px; height: 36px;"></i>
                            <span style="font-size: 0.9rem; color: var(--text-muted);">Cargando errores desde el servidor...</span>
                        </div>
                    </td>
                </tr>
            `;
            if (window.lucide) lucide.createIcons();
        }

        // Render disabled placeholder paginator on first load if container is empty
        if (paginatorContainer && paginatorContainer.innerHTML === '') {
            paginatorContainer.innerHTML = `
                <div class="pagination-wrapper" style="opacity: 0.5; pointer-events: none;">
                    <div class="pagination-size">
                        <span style="font-size: 0.85rem; color: var(--text-muted);">Mostrar</span>
                        <select disabled><option>${dltPageSize}</option></select>
                        <span style="font-size: 0.85rem; color: var(--text-muted);">por página</span>
                    </div>
                    <div class="pagination-info">Cargando paginación...</div>
                    <div class="pagination-controls">
                        <button class="btn btn-secondary btn-sm btn-icon-only" disabled><i data-lucide="chevrons-left"></i></button>
                        <button class="btn btn-secondary btn-sm btn-icon-only" disabled><i data-lucide="chevron-left"></i></button>
                        <button class="btn btn-sm btn-primary pagination-btn" style="min-width: 32px;" disabled>${dltCurrentPage}</button>
                        <button class="btn btn-secondary btn-sm btn-icon-only" disabled><i data-lucide="chevron-right"></i></button>
                        <button class="btn btn-secondary btn-sm btn-icon-only" disabled><i data-lucide="chevrons-right"></i></button>
                    </div>
                </div>
            `;
            if (window.lucide) lucide.createIcons();
        }
    }

    try {
        // Initialize state from DOM on first fetch if all state variables are empty
        if (!dltFilterMs && !dltFilterTopic && !dltFilterStatus && !dltFilterType && !dltFilterSearch) {
            dltFilterSearch = document.getElementById('input-search-dlt')?.value.trim() || '';
            dltFilterMs = document.getElementById('select-filter-dlt-ms')?.value || '';
            dltFilterTopic = document.getElementById('select-filter-dlt-topic')?.value || '';
            dltFilterStatus = document.getElementById('select-filter-dlt-status')?.value || '';
            dltFilterType = document.getElementById('select-filter-dlt-type')?.value || '';
        }

        const searchQuery = dltFilterSearch;
        const msFilter = dltFilterMs;
        const topicFilter = dltFilterTopic;
        const statusFilter = dltFilterStatus;
        const typeFilter = dltFilterType;

        const params = new URLSearchParams({
            page: isRealtimeUpdate ? 0 : dltCurrentPage - 1,
            size: isRealtimeUpdate ? 0 : dltPageSize,
            microservice: msFilter,
            microserviceMode: dltFilterMsMode,
            topic: topicFilter,
            topicMode: dltFilterTopicMode,
            status: statusFilter,
            statusMode: dltFilterStatusMode,
            errorType: typeFilter,
            errorTypeMode: dltFilterTypeMode,
            search: searchQuery,
            loadFilters: loadFilters,
            loadDistinct: loadDistinct
        });

        const response = await fetch(`${API_BASE}/dlt/list?${params.toString()}`, { signal: signal });
        if (!response.ok) throw new Error('DLT list API error');
        const json = await response.json();
        const resData = json.data || {};

        const totalItems = resData.totalItems || 0;
        const totalPages = resData.totalPages || 0;
        dltTotalItems = totalItems;
        dltTotalPages = totalPages;

        // Update UI panels related to DLT console
        updateHeaderTimestamp();

        if (loadFilters && loadDistinct && resData.distinctMicroservices) {
            populateDltDropdownFilters(
                resData.distinctMicroservices,
                resData.distinctTopics,
                resData.distinctErrorTypes,
                resData.pendingCount,
                resData.successCount,
                resData.failedCount,
                resData.inProgressCount
            );
        }

        if (loadFilters && resData.pendingCount !== -1) {
            renderDltSummaryStats(
                resData.pendingCount || 0,
                resData.successCount || 0,
                resData.failedCount || 0,
                totalItems
            );
        } else {
            const lblTotal = document.getElementById('lbl-dlt-stat-total');
            if (lblTotal) lblTotal.textContent = totalItems;
        }

        if (isRealtimeUpdate) {
            // Only update page text and pagination wrapper, do not touch the table body data
            const lblSummary = document.getElementById('lbl-dlt-summary');
            if (lblSummary) {
                lblSummary.textContent = `Mostrando ${dltData.length} de ${totalItems} errores`;
            }
            renderDltPagination(totalItems);
        } else {
            dltData = resData.items || [];
            if (dltData) {
                dltData.forEach(item => dltItemsCache.set(item.dltId, item));
            }
            renderDltTable(totalItems, totalPages);
        }

        // Re-render microservices because DLT list changes might affect the "PROCESANDO" health status of cards
        renderMicroserviceHealthChecklist();
        renderMicroservicesView();
    } catch (error) {
        if (error.name === 'AbortError') {
            return; // Quietly ignore intentionally aborted request
        }
        console.error('Failed to load DLT errors list:', error);
        showToast('Error de Carga', 'No se pudieron recuperar los errores DLT.', 'error');
    }
}

// Master loader function (runs on startup or manual refresh)
async function loadAllData() {
    try {
        const activeTab = document.querySelector('.menu-item.active');
        const isDltTabActive = activeTab && activeTab.getAttribute('data-target') === 'view-dlt';

        const promises = [
            fetchGlobalMetrics(),
            fetchTopics()
        ];

        if (isDltTabActive) {
            promises.push(fetchDltList(true, true, false));
        } else {
            dltDataStale = true;
        }

        await Promise.all(promises);
    } catch (error) {
        console.error('Failed to load full metrics data:', error);
    }
}

function updateHeaderTimestamp() {
    const txtUpdate = document.getElementById('txt-last-update');
    if (!txtUpdate) return;
    const now = new Date();
    const timeStr = now.toTimeString().split(' ')[0];
    txtUpdate.textContent = `Actualizado: ${timeStr}`;
}

// Render Overview tab cards and progress bars (safely handling merged success rate metric)
function renderDashboardSummary() {
    if (!globalMetricsData) return;

    // Success rate calculation
    const successRate = globalMetricsData.overallSuccessRate || 0;

    // Update the new Success Rate badge if it exists
    const badgeEl = document.getElementById('lbl-success-percent-badge');
    if (badgeEl) {
        badgeEl.textContent = `${successRate.toFixed(1)}%`;
    }

    // Support legacy circular gauge if present in DOM (for robustness)
    const gaugeTextEl = document.getElementById('gauge-percentage-text');
    if (gaugeTextEl) gaugeTextEl.textContent = `${successRate.toFixed(1)}%`;

    const gaugeCircleEl = document.getElementById('gauge-progress-circle');
    if (gaugeCircleEl) {
        const circumference = 238.8;
        const offset = circumference - (circumference * successRate) / 100;
        gaugeCircleEl.style.strokeDashoffset = offset;
    }

    // Card values update
    document.getElementById('val-total-received').textContent = formatNum(globalMetricsData.totalMsgReceived);
    document.getElementById('val-total-success').textContent = formatNum(globalMetricsData.totalMsgSuccessfully);

    const valSuccessRateEl = document.getElementById('val-success-rate');
    if (valSuccessRateEl) valSuccessRateEl.textContent = `${successRate.toFixed(2)}%`;

    document.getElementById('lbl-success-percent').textContent = `${successRate.toFixed(2)}% del tráfico total procesado con éxito.`;
    document.getElementById('pb-success-rate').style.width = `${successRate}%`;

    const pendingVal = globalMetricsData.totalMsgPendingProcessing || 0;
    document.getElementById('val-total-pending').textContent = formatNum(pendingVal);

    const totalRec = globalMetricsData.totalMsgReceived || 1;
    const pendingPercent = Math.min((pendingVal * 100) / totalRec, 100);
    document.getElementById('pb-pending-rate').style.width = `${pendingPercent}%`;

    const dltRemaining = globalMetricsData.totalMsgDLQRemaining || 0;
    const dltReprocessed = globalMetricsData.totalMsgReprocessedSuccessfully || 0;
    const dltTotal = globalMetricsData.totalMsgDLQ || 0;

    document.getElementById('val-total-dlt').textContent = formatNum(dltRemaining);
    document.getElementById('val-dlt-reprocessed').textContent = `${formatNum(dltReprocessed)} rep.`;
    document.getElementById('lbl-dlt-historic').textContent = formatNum(dltTotal);
    document.getElementById('lbl-dlt-topics').textContent = globalMetricsData.totalTopicsDLQ;

    if (dltRemaining > 0) {
        document.getElementById('lbl-dlt-subtext').textContent = `${dltRemaining} errores DLT restantes.`;
        document.getElementById('lbl-dlt-subtext').style.color = 'var(--danger)';
    } else {
        document.getElementById('lbl-dlt-subtext').textContent = 'Cero errores DLT pendientes.';
        document.getElementById('lbl-dlt-subtext').style.color = 'var(--success)';
    }

    const dltPercent = dltTotal > 0 ? Math.min((dltRemaining * 100) / dltTotal, 100) : 0;
    document.getElementById('pb-dlt-rate').style.width = `${dltPercent}%`;

    checkMetricIncrements();
}

// Hide the confirmation modal programmatically by triggering its cleanup (optionally filtered by modal title)
function hideConfirmModalProgrammatically(resolveValue = false, onlyForTitles = []) {
    if (typeof currentModalCleanup === 'function') {
        const titleEl = document.getElementById('confirm-modal-title');
        const currentTitle = titleEl ? titleEl.textContent : '';
        if (onlyForTitles.length === 0 || onlyForTitles.includes(currentTitle)) {
            currentModalCleanup(resolveValue);
        }
    }
}

// Disconnect the SSE connection completely and clean up all related timers and flags
function disconnectSSE(logMessage) {
    if (sseSource) {
        sseSource.onerror = null;
        sseSource.close();
        sseSource = null;
    }

    // Stop any active level run when disconnected
    if (activeLevelRun) {
        stopActiveLevelRun('DESCONECTADO');
    }

    // Clear all inactivity and countdown timers
    if (sseInactivityTimeoutId) {
        clearTimeout(sseInactivityTimeoutId);
        sseInactivityTimeoutId = null;
    }
    if (sseDisconnectCountdownTimeoutId) {
        clearTimeout(sseDisconnectCountdownTimeoutId);
        sseDisconnectCountdownTimeoutId = null;
    }
    if (sseInactivityCountdownInterval) {
        clearInterval(sseInactivityCountdownInterval);
        sseInactivityCountdownInterval = null;
    }
    if (sseConnectionLossTimeoutId) {
        clearTimeout(sseConnectionLossTimeoutId);
        sseConnectionLossTimeoutId = null;
    }
    if (sseConnectionLossCountdownInterval) {
        clearInterval(sseConnectionLossCountdownInterval);
        sseConnectionLossCountdownInterval = null;
    }
    if (trafficActivityTimeoutId) {
        clearTimeout(trafficActivityTimeoutId);
        trafficActivityTimeoutId = null;
    }

    isShowingInactivityModal = false;
    isShowingConnectionLossModal = false;

    if (logMessage) {
        logAction(logMessage);
    }

    updateActivityStatus('disconnected');
    updateTrafficBadgeStatus('disconnected');
}

// Reset the 20-second inactivity timer and programmatically dismiss the modal if open
function resetSseInactivityTimer() {
    // Clear the inactivity check timer
    if (sseInactivityTimeoutId) {
        clearTimeout(sseInactivityTimeoutId);
        sseInactivityTimeoutId = null;
    }
    // Clear countdown timers if they are running
    if (sseDisconnectCountdownTimeoutId) {
        clearTimeout(sseDisconnectCountdownTimeoutId);
        sseDisconnectCountdownTimeoutId = null;
    }
    if (sseInactivityCountdownInterval) {
        clearInterval(sseInactivityCountdownInterval);
        sseInactivityCountdownInterval = null;
    }

    // If we were showing the inactivity warning modal and we just got an event,
    // we can close the modal programmatically by resolving it as true (proseguir)
    if (isShowingInactivityModal) {
        isShowingInactivityModal = false;
        hideConfirmModalProgrammatically(true, ['Monitoreo Inactivo', 'Procesamiento Inactivo']);
    }

    // Schedule the next inactivity check in 20 seconds only if it hasn't been shown in this launch
    if (sseSource && !inactivityPromptShownThisLaunch) {
        sseInactivityTimeoutId = setTimeout(() => {
            if (document.visibilityState === 'hidden') {
                resetSseInactivityTimer();
            } else {
                triggerSseInactivityPrompt();
            }
        }, 20000);
    }
}

// Trigger the inactivity confirmation prompt with a 1-minute countdown
function triggerSseInactivityPrompt() {
    if (!sseSource) return;
    if (inactivityPromptShownThisLaunch) return;
    if (typeof currentModalCleanup === 'function') {
        inactivityPromptShownThisLaunch = false;
        resetSseInactivityTimer();
        return;
    }

    inactivityPromptShownThisLaunch = true;
    logAction("Inactividad de SSE detectada: no se recibieron eventos en 20 segundos.");
    isShowingInactivityModal = true;

    let secondsLeft = 60;

    // Check if we are processing a level block
    if (activeLevelRun) {
        const getMessageText = (sec) =>
            `El sistema no ha detectado eventos en los últimos 20 segundos. ¿Ya terminó de procesar el bloque del nivel seleccionado (${activeLevelRun.versionName})? Se desconectará automáticamente en ${sec} segundos si no responde.`;

        sseInactivityCountdownInterval = setInterval(() => {
            secondsLeft--;
            const messageEl = document.getElementById('confirm-modal-message');
            if (messageEl) {
                messageEl.textContent = getMessageText(secondsLeft);
            }
            if (secondsLeft <= 0) {
                clearInterval(sseInactivityCountdownInterval);
                sseInactivityCountdownInterval = null;
            }
        }, 1000);

        sseDisconnectCountdownTimeoutId = setTimeout(() => {
            if (sseInactivityCountdownInterval) {
                clearInterval(sseInactivityCountdownInterval);
                sseInactivityCountdownInterval = null;
            }
            hideConfirmModalProgrammatically(false, ['Monitoreo Inactivo', 'Procesamiento Inactivo']);

            const finishedRunName = activeLevelRun ? activeLevelRun.versionName : '';
            pauseSSE(`Monitoreo pausado automáticamente por inactividad persistente (1 minuto sin respuesta) (${finishedRunName}).`);

            // Redirigir a pestaña de resumen
            const summaryTab = document.getElementById('menu-item-level-summary');
            if (summaryTab) summaryTab.click();
        }, 60000);

        showConfirmModal(
            'Procesamiento Inactivo',
            getMessageText(secondsLeft),
            'warning',
            'Sí, ver resumen',
            'No, mantener conectado'
        ).then((confirmed) => {
            if (sseInactivityCountdownInterval) {
                clearInterval(sseInactivityCountdownInterval);
                sseInactivityCountdownInterval = null;
            }
            if (sseDisconnectCountdownTimeoutId) {
                clearTimeout(sseDisconnectCountdownTimeoutId);
                sseDisconnectCountdownTimeoutId = null;
            }
            isShowingInactivityModal = false;

            const finishedRunName = activeLevelRun ? activeLevelRun.versionName : '';
            if (confirmed) {
                // "Sí, ver resumen" clicked
                logAction(`Respuesta de inactividad: Sí, ver resumen (Monitoreo terminado como completado para ${finishedRunName}).`);
                stopActiveLevelRun('COMPLETADO');
                disconnectSSE(`Monitoreo finalizado por usuario. SSE desconectado (${finishedRunName}).`);

                // Redirigir a pestaña de resumen
                const summaryTab = document.getElementById('menu-item-level-summary');
                if (summaryTab) summaryTab.click();
            } else {
                // "No, mantener conectado" clicked
                logAction(`Respuesta de inactividad: No, mantener conectado (Conexión mantenida activa para ${finishedRunName}).`);
                resetSseInactivityTimer();
            }
        });
    } else {
        // Fallback to original non-level prompt
        const getMessageText = (sec) =>
            `El sistema no ha recibido eventos en 20 segundos. ¿Deseas mantener la conexión activa o desconectarla? Se desconectará automáticamente en ${sec} segundos si no prosigues.`;

        sseInactivityCountdownInterval = setInterval(() => {
            secondsLeft--;
            const messageEl = document.getElementById('confirm-modal-message');
            if (messageEl) {
                messageEl.textContent = getMessageText(secondsLeft);
            }
            if (secondsLeft <= 0) {
                clearInterval(sseInactivityCountdownInterval);
                sseInactivityCountdownInterval = null;
            }
        }, 1000);

        sseDisconnectCountdownTimeoutId = setTimeout(() => {
            if (sseInactivityCountdownInterval) {
                clearInterval(sseInactivityCountdownInterval);
                sseInactivityCountdownInterval = null;
            }
            hideConfirmModalProgrammatically(false, ['Monitoreo Inactivo', 'Procesamiento Inactivo']);
            pauseSSE("Monitoreo pausado automáticamente por inactividad persistente (1 minuto sin respuesta).");
        }, 60000);

        showConfirmModal(
            'Monitoreo Inactivo',
            getMessageText(secondsLeft),
            'warning',
            'Proseguir',
            'Desconectar'
        ).then((confirmed) => {
            if (sseInactivityCountdownInterval) {
                clearInterval(sseInactivityCountdownInterval);
                sseInactivityCountdownInterval = null;
            }
            if (sseDisconnectCountdownTimeoutId) {
                clearTimeout(sseDisconnectCountdownTimeoutId);
                sseDisconnectCountdownTimeoutId = null;
            }
            isShowingInactivityModal = false;

            if (confirmed) {
                logAction("Respuesta de inactividad: Proseguir (Conexión en tiempo real mantenida activa).");
                resetSseInactivityTimer();
            } else {
                logAction("Respuesta de inactividad: Desconectar (Monitoreo finalizado).");
                disconnectSSE("Monitoreo finalizado. SSE desconectado por el usuario.");
            }
        });
    }
}

// Helper to sort microservices by status priority (Alert > Processing > Healthy) and name
function sortMicroservices(microservices) {
    if (!microservices) return [];
    const isActiveRun = activeLevelRun && activeLevelRun.status === 'PROCESANDO';
    return [...microservices].sort((a, b) => {
        const aRemaining = a.msgDLQRemaining || 0;
        const bRemaining = b.msgDLQRemaining || 0;

        const aProcessing = (isActiveRun && a.msgPending > 0) || !!a.reprocessing;
        const bProcessing = (isActiveRun && b.msgPending > 0) || !!b.reprocessing;

        let aWeight = 2; // Healthy
        if (aRemaining > 0) aWeight = 0; // Alert DLT
        else if (aProcessing) aWeight = 1; // Processing

        let bWeight = 2;
        if (bRemaining > 0) bWeight = 0;
        else if (bProcessing) bWeight = 1;

        if (aWeight !== bWeight) {
            return aWeight - bWeight;
        }

        if (aWeight === 0 && aRemaining !== bRemaining) {
            return bRemaining - aRemaining; // More DLT errors first
        }
        if (aWeight === 1 && a.msgPending !== b.msgPending) {
            return b.msgPending - a.msgPending; // More pending messages first
        }

        return (a.ms || '').localeCompare(b.ms || '');
    });
}

// Render microservices health checklist in Overview side-panel
function renderMicroserviceHealthChecklist() {
    const container = document.getElementById('container-health-checklist');
    if (!container) return;
    container.innerHTML = '';

    if (!globalMetricsData || !globalMetricsData.microservices || globalMetricsData.microservices.length === 0) {
        container.innerHTML = `
            <div style="font-size: 0.8rem; color: var(--text-muted); text-align: center; padding: 12px 0;">
                No hay servicios registrados.
            </div>
        `;
        return;
    }

    const sortedMs = sortMicroservices(globalMetricsData.microservices);
    const isActiveRun = activeLevelRun && activeLevelRun.status === 'PROCESANDO';
    sortedMs.forEach(ms => {
        const remaining = ms.msgDLQRemaining || 0;

        let dotClass = 'health-dot-green';
        let statusText = 'HEALTHY';
        let statusColor = 'var(--success)';

        const offset = (globalMetricsData && globalMetricsData.timestamp) ? (globalMetricsData.timestamp - Date.now()) : 0;
        const isRecent = ms.lastMessageTimestamp && ((Date.now() + offset) - ms.lastMessageTimestamp <= 5000);
        const isProcessing = (isActiveRun && (ms.msgPending > 0 || isRecent)) || !!ms.reprocessing;

        if (remaining > 0) {
            dotClass = 'health-dot-red';
            statusText = `${remaining} DLTs`;
            statusColor = 'var(--danger)';
        }

        if (isProcessing) {
            dotClass = 'health-dot-warning health-dot-processing-blink';
        }

        const item = document.createElement('div');
        item.className = 'health-item';
        item.innerHTML = `
            <div class="health-item-name">
                <div class="health-dot ${dotClass}"></div>
                <span>${ms.ms}</span>
            </div>
            <span style="font-size: 0.72rem; font-weight: 700; color: ${statusColor}">
                ${statusText}
            </span>
        `;
        container.appendChild(item);
    });
}

// Render Microservices tab
function renderMicroservicesView() {
    const container = document.getElementById('container-ms-cards');
    if (!container) return;
    container.innerHTML = '';

    if (!globalMetricsData || !globalMetricsData.microservices || globalMetricsData.microservices.length === 0) {
        container.innerHTML = `
            <div class="empty-state" style="grid-column: 1 / -1;">
                <i data-lucide="server" style="width: 48px; height: 48px;"></i>
                <p>No se encontraron microservicios registrados en el monitor.</p>
            </div>
        `;
        if (window.lucide) lucide.createIcons();
        return;
    }

    const sortedMs = sortMicroservices(globalMetricsData.microservices);
    const isActiveRun = activeLevelRun && activeLevelRun.status === 'PROCESANDO';
    sortedMs.forEach(ms => {
        const card = document.createElement('div');
        card.className = 'ms-card';

        const rate = ms.successRate || 0;
        const dltCount = ms.msgDLQRemaining;
        const isHealthy = dltCount === 0;

        const offset = (globalMetricsData && globalMetricsData.timestamp) ? (globalMetricsData.timestamp - Date.now()) : 0;
        const isRecent = ms.lastMessageTimestamp && ((Date.now() + offset) - ms.lastMessageTimestamp <= 5000);
        const isProcessing = (isActiveRun && (ms.msgPending > 0 || isRecent)) || !!ms.reprocessing;

        let cpuIconClass = '';
        let cpuIconColor = isHealthy ? 'var(--success)' : 'var(--danger)';

        let statusBadgeText = isHealthy ? 'SALUDABLE' : 'ALERTA DLT';
        let statusBadgeClass = isHealthy ? '' : 'ms-badge-danger';

        if (isProcessing) {
            cpuIconClass = 'pulse-processing-icon';
            cpuIconColor = 'var(--warning)';
            statusBadgeText = 'PROCESANDO';
            statusBadgeClass = 'badge-pulsing-warning';
        }

        const runToUse = activeLevelRun || (levelRuns.length > 0 ? levelRuns[0] : null);
        let msDurationLabel = 'Duración Real';
        let msDurationValue = '0s';
        if (runToUse) {
            msDurationLabel = 'Duración Real';
            const offset = (globalMetricsData && globalMetricsData.timestamp) ? (globalMetricsData.timestamp - Date.now()) : 0;
            const adjustedStartTime = parseDate(runToUse.startTime).getTime() + offset;
            if (ms.lastMessageTimestamp && ms.lastMessageTimestamp >= adjustedStartTime) {
                const msRealDurationSecs = Math.round((ms.lastMessageTimestamp - adjustedStartTime) / 1000);
                msDurationValue = formatDurationSecs(msRealDurationSecs);
            } else {
                msDurationValue = '0s';
            }
        } else {
            msDurationLabel = 'Duración Real';
            msDurationValue = '0s';
        }

        let isRealDurationActive = false;
        if (activeLevelRun && activeLevelRun.status === 'PROCESANDO' && globalMetricsData && globalMetricsData.lastMessageTimestamp) {
            const offset = (globalMetricsData && globalMetricsData.timestamp) ? (globalMetricsData.timestamp - Date.now()) : 0;
            const timeSinceLastMsg = (Date.now() + offset) - globalMetricsData.lastMessageTimestamp;
            if (timeSinceLastMsg <= 5000) {
                isRealDurationActive = true;
            }
        }

        let msDurationColor = 'var(--success)';
        if (isRealDurationActive) {
            msDurationColor = 'var(--warning)';
        }

        card.innerHTML = `
            <div class="ms-card-header">
                <div class="ms-name-section">
                    <h3>${ms.ms}</h3>
                    <span class="ms-badge ${statusBadgeClass}">${statusBadgeText}</span>
                </div>
                <i data-lucide="cpu" class="${cpuIconClass}" style="color: ${cpuIconColor};"></i>
            </div>
            <div class="ms-stats" style="grid-template-columns: repeat(3, 1fr);">
                <div class="ms-stat-item">
                    <span class="ms-stat-label">Recibidos</span>
                    <span class="ms-stat-value">${formatNum(ms.msgReceived)}</span>
                </div>
                <div class="ms-stat-item">
                    <span class="ms-stat-label">Exitosos</span>
                    <span class="ms-stat-value" style="color: var(--success);">${formatNum(ms.msgSuccess)}</span>
                </div>
                <div class="ms-stat-item">
                    <span class="ms-stat-label">Pendientes</span>
                    <span class="ms-stat-value">${formatNum(ms.msgPending)}</span>
                </div>
                <div class="ms-stat-item">
                    <span class="ms-stat-label">Éxito Rate</span>
                    <span class="ms-stat-value" style="color: ${rate >= 95 ? 'var(--success)' : (rate >= 80 ? 'var(--warning)' : 'var(--danger)')}">${rate.toFixed(1)}%</span>
                </div>
                <div class="ms-stat-item">
                    <span class="ms-stat-label">DLT Restante</span>
                    <span class="ms-stat-value" style="color: ${dltCount > 0 ? 'var(--danger)' : 'var(--text-muted)'}">${formatNum(dltCount)}</span>
                </div>
                <div class="ms-stat-item">
                    <span class="ms-stat-label">${msDurationLabel}</span>
                    <span class="ms-stat-value ms-real-duration-value" style="color: ${msDurationColor};">${msDurationValue}</span>
                </div>
            </div>
            <div style="display: flex; flex-direction: column; gap: 8px;">
                <div style="display: flex; justify-content: space-between; font-size: 0.75rem; color: var(--text-muted);">
                    <span>Tasa de Procesamiento con Éxito</span>
                    <span>${rate.toFixed(1)}%</span>
                </div>
                <div class="progress-bar-container">
                    <div class="progress-bar-fill progress-bar-success" style="width: ${rate}%"></div>
                </div>
            </div>
            <div class="btn-action-group" style="margin-top: auto;">
                <button class="btn btn-secondary btn-sm" onclick="filterDltByMs('${ms.ms}')" style="flex-grow: 1;">
                    <i data-lucide="eye" style="width: 14px; height: 14px;"></i> Ver DLTs
                </button>
                <button class="btn btn-primary btn-sm btn-reprocess-ms" onclick="triggerReprocessMS('${ms.ms}', this)" ${dltCount === 0 ? 'disabled' : ''} style="flex-grow: 1;">
                    <i data-lucide="play" style="width: 14px; height: 14px;"></i> Reprocesar
                </button>
            </div>
        `;

        container.appendChild(card);
    });

    if (window.lucide) lucide.createIcons();
}

// Render Topics tab
function renderTopicsTable() {
    const tbody = document.getElementById('tbody-topics');
    if (!tbody) return;
    tbody.innerHTML = '';

    const query = document.getElementById('input-search-topics').value.toLowerCase().trim();

    const filteredTopics = topicsData.filter(topic => {
        return topic.topic.toLowerCase().includes(query) ||
            (topic.microservices && topic.microservices.some(ms => ms.toLowerCase().includes(query)));
    });

    // Update sort headers indicators in HTML
    updateTopicsSortHeaders();

    // Sort filtered topics
    filteredTopics.sort((a, b) => {
        let valA = a[topicsSortKey];
        let valB = b[topicsSortKey];

        // Handle string comparison for topic
        if (typeof valA === 'string') {
            valA = valA.toLowerCase();
            valB = (valB || '').toLowerCase();
            if (valA < valB) return topicsSortDir === 'asc' ? -1 : 1;
            if (valA > valB) return topicsSortDir === 'asc' ? 1 : -1;
            return 0;
        }

        // Handle numeric comparison for others
        valA = valA || 0;
        valB = valB || 0;
        return topicsSortDir === 'asc' ? valA - valB : valB - valA;
    });

    document.getElementById('lbl-topics-summary').textContent = `Mostrando ${filteredTopics.length} de ${topicsData.length} topics`;

    const totalItems = filteredTopics.length;
    const totalPages = Math.ceil(totalItems / topicsPageSize);

    // Ensure current page is valid
    if (topicsCurrentPage > totalPages && totalPages > 0) {
        topicsCurrentPage = totalPages;
    }
    if (topicsCurrentPage < 1) {
        topicsCurrentPage = 1;
    }

    const startIndex = (topicsCurrentPage - 1) * topicsPageSize;
    const endIndex = startIndex + topicsPageSize;
    const paginatedTopics = filteredTopics.slice(startIndex, endIndex);

    if (paginatedTopics.length === 0) {
        tbody.innerHTML = `
            <tr>
                <td colspan="8">
                    <div class="empty-state">
                        <i data-lucide="layers" style="width: 40px; height: 40px;"></i>
                        <p>No se encontraron topics que coincidan con la búsqueda o filtros.</p>
                    </div>
                </td>
            </tr>
        `;
        const paginatorContainer = document.getElementById('topics-pagination');
        if (paginatorContainer) paginatorContainer.innerHTML = '';
        if (window.lucide) lucide.createIcons();
        return;
    }

    paginatedTopics.forEach(topic => {
        const tr = document.createElement('tr');
        const rate = topic.successRate || 0;
        const dltCount = topic.msgDLQRemaining || 0;
        const totalDlt = topic.msgDLT || 0;

        tr.innerHTML = `
            <td style="font-weight: 600; color: white;">${topic.topic}</td>
            <td>
                <div style="display: flex; flex-wrap: wrap; gap: 4px;">
                    ${(topic.microservices || []).map(ms => `<span style="background: rgba(255,255,255,0.05); padding: 2px 6px; border-radius: 4px; font-size: 0.75rem; border: 1px solid var(--border-color);">${ms}</span>`).join('')}
                </div>
            </td>
            <td>${formatNum(topic.msgReceived)}</td>
            <td>${formatNum(topic.msgSuccess)}</td>
            <td>${formatNum(topic.msgPending)}</td>
            <td>
                <span style="color: ${dltCount > 0 ? 'var(--danger)' : 'var(--text-muted)'}; font-weight: ${dltCount > 0 ? '700' : '400'}">
                    ${dltCount}
                </span>
                <span style="color: var(--text-muted); font-size: 0.75rem;">/ ${totalDlt}</span>
            </td>
            <td>
                <span style="color: ${rate >= 95 ? 'var(--success)' : (rate >= 80 ? 'var(--warning)' : 'var(--danger)')}; font-weight: 700;">
                    ${rate.toFixed(1)}%
                </span>
            </td>
            <td>
                <div class="btn-action-group">
                    <button class="btn btn-secondary btn-sm" onclick="filterDltByTopic('${topic.topic}', '${topic.microservices && topic.microservices.length > 0 ? topic.microservices[0] : ''}')">
                        <i data-lucide="eye" style="width: 12px; height: 12px;"></i> Ver DLTs
                    </button>
                    <button class="btn btn-primary btn-sm" onclick="triggerReprocessTopic('${topic.topic}', this)" ${dltCount === 0 ? 'disabled' : ''}>
                        <i data-lucide="play" style="width: 12px; height: 12px;"></i> Reprocesar
                    </button>
                </div>
            </td>
        `;

        tbody.appendChild(tr);
    });

    renderTopicsPagination(totalItems);

    if (window.lucide) lucide.createIcons();
}

// Update Topics sort header indicators
function updateTopicsSortHeaders() {
    const headers = document.querySelectorAll('#view-topics th.sortable');
    headers.forEach(th => {
        const key = th.getAttribute('data-sort-key');
        const icon = th.querySelector('.sort-icon');
        if (!icon) return;

        if (key === topicsSortKey) {
            icon.textContent = topicsSortDir === 'asc' ? ' ▲' : ' ▼';
            th.style.color = 'var(--primary)';
        } else {
            icon.textContent = ' ⇅';
            th.style.color = '';
        }
    });
}

// Render dynamic pagination controls for Topics table
function renderTopicsPagination(totalItems) {
    const container = document.getElementById('topics-pagination');
    if (!container) return;

    if (totalItems === 0) {
        container.innerHTML = '';
        return;
    }

    const totalPages = Math.ceil(totalItems / topicsPageSize);

    // Ensure current page is valid
    if (topicsCurrentPage > totalPages) {
        topicsCurrentPage = totalPages;
    }
    if (topicsCurrentPage < 1) {
        topicsCurrentPage = 1;
    }

    const startItem = (topicsCurrentPage - 1) * topicsPageSize + 1;
    const endItem = Math.min(topicsCurrentPage * topicsPageSize, totalItems);

    // Build Page Size selector HTML
    let pageSizeSelector = `
        <div class="pagination-size">
            <span style="font-size: 0.85rem; color: var(--text-muted);">Mostrar</span>
            <select id="select-topics-page-size">
                <option value="5" ${topicsPageSize === 5 ? 'selected' : ''}>5</option>
                <option value="10" ${topicsPageSize === 10 ? 'selected' : ''}>10</option>
                <option value="25" ${topicsPageSize === 25 ? 'selected' : ''}>25</option>
                <option value="50" ${topicsPageSize === 50 ? 'selected' : ''}>50</option>
            </select>
            <span style="font-size: 0.85rem; color: var(--text-muted);">por página</span>
        </div>
    `;

    // Build Info text
    let infoText = `
        <div class="pagination-info">
            Mostrando <strong>${startItem}</strong> - <strong>${endItem}</strong> de <strong>${totalItems}</strong> topics
        </div>
    `;

    // Build Page controls HTML (First, Prev, Page numbers, Next, Last)
    let pageControls = `
        <div class="pagination-controls">
    `;

    // First and Prev buttons
    pageControls += `
        <button class="btn btn-secondary btn-sm btn-icon-only pagination-btn" ${topicsCurrentPage === 1 ? 'disabled' : ''} onclick="changeTopicsPage(1)" title="Primera página">
            <i data-lucide="chevrons-left"></i>
        </button>
        <button class="btn btn-secondary btn-sm btn-icon-only pagination-btn" ${topicsCurrentPage === 1 ? 'disabled' : ''} onclick="changeTopicsPage(${topicsCurrentPage - 1})" title="Página anterior">
            <i data-lucide="chevron-left"></i>
        </button>
    `;

    // Calculate start and end page for visible page numbers (maximum 5 visible pages)
    let startPage = Math.max(1, topicsCurrentPage - 2);
    let endPage = Math.min(totalPages, topicsCurrentPage + 2);

    if (startPage === 1) {
        endPage = Math.min(totalPages, 5);
    }
    if (endPage === totalPages) {
        startPage = Math.max(1, totalPages - 4);
    }

    for (let i = startPage; i <= endPage; i++) {
        pageControls += `
            <button class="btn btn-sm ${i === topicsCurrentPage ? 'btn-primary' : 'btn-secondary'} pagination-btn" style="min-width: 32px;" onclick="changeTopicsPage(${i})">
                ${i}
            </button>
        `;
    }

    // Next and Last buttons
    pageControls += `
        <button class="btn btn-secondary btn-sm btn-icon-only pagination-btn" ${topicsCurrentPage === totalPages ? 'disabled' : ''} onclick="changeTopicsPage(${topicsCurrentPage + 1})" title="Página siguiente">
            <i data-lucide="chevron-right"></i>
        </button>
        <button class="btn btn-secondary btn-sm btn-icon-only pagination-btn" ${topicsCurrentPage === totalPages ? 'disabled' : ''} onclick="changeTopicsPage(${totalPages})" title="Última página">
            <i data-lucide="chevrons-right"></i>
        </button>
    `;

    pageControls += `</div>`;

    container.innerHTML = `
        <div class="pagination-wrapper">
            ${pageSizeSelector}
            ${infoText}
            ${pageControls}
        </div>
    `;

    // Add event listener to page size dropdown
    document.getElementById('select-topics-page-size').addEventListener('change', (e) => {
        topicsPageSize = parseInt(e.target.value);
        topicsCurrentPage = 1;
        renderTopicsTable();
    });

    if (window.lucide) lucide.createIcons();
}

// Global callback for changing pagination page in Topics
window.changeTopicsPage = function (page) {
    topicsCurrentPage = page;
    renderTopicsTable();
};

// Fill DLT Filters options from backend lists
function populateDltDropdownFilters(distinctMicroservices = [], distinctTopics = [], distinctErrorTypes = [], pendingCount = 0, successCount = 0, failedCount = 0, inProgressCount = 0) {
    const selectMs = document.getElementById('select-filter-dlt-ms');
    const selectTopic = document.getElementById('select-filter-dlt-topic');
    const selectType = document.getElementById('select-filter-dlt-type');
    const selectStatus = document.getElementById('select-filter-dlt-status');

    if (!selectMs || !selectTopic || !selectType) return;

    // Render Microservices
    selectMs.innerHTML = '<option value="">Todos los Microservicios</option>';
    let msExists = distinctMicroservices.includes(dltFilterMs);
    if (dltFilterMs && !msExists) {
        selectMs.innerHTML += `<option value="${dltFilterMs}" selected>${dltFilterMs}</option>`;
    }
    distinctMicroservices.forEach(ms => {
        if (ms !== dltFilterMs) {
            selectMs.innerHTML += `<option value="${ms}">${ms}</option>`;
        } else if (msExists) {
            selectMs.innerHTML += `<option value="${ms}" selected>${ms}</option>`;
        }
    });

    // Render Topics
    selectTopic.innerHTML = '<option value="">Todos los Topics</option>';
    let topicExists = distinctTopics.includes(dltFilterTopic);
    if (dltFilterTopic && !topicExists) {
        selectTopic.innerHTML += `<option value="${dltFilterTopic}" selected>${dltFilterTopic}</option>`;
    }
    distinctTopics.forEach(topic => {
        if (topic !== dltFilterTopic) {
            selectTopic.innerHTML += `<option value="${topic}">${topic}</option>`;
        } else if (topicExists) {
            selectTopic.innerHTML += `<option value="${topic}" selected>${topic}</option>`;
        }
    });

    // Render Error Types
    selectType.innerHTML = '<option value="">Todos los Tipos de Error</option>';
    const seenTypes = new Set();
    if (dltFilterType) {
        const shortSelected = shortenErrorType(dltFilterType);
        seenTypes.add(shortSelected);
        selectType.innerHTML += `<option value="${shortSelected}" selected>${shortSelected}</option>`;
    }
    distinctErrorTypes.forEach(type => {
        const short = shortenErrorType(type);
        if (!seenTypes.has(short)) {
            seenTypes.add(short);
            selectType.innerHTML += `<option value="${short}">${short}</option>`;
        }
    });

    // Render Statuses
    if (selectStatus) {
        const statuses = [
            { value: 'PENDING', label: 'PENDING', count: pendingCount },
            { value: 'IN_PROGRESS', label: 'IN_PROGRESS', count: inProgressCount },
            { value: 'SUCCESS', label: 'SUCCESS', count: successCount },
            { value: 'FAILED', label: 'FAILED', count: failedCount }
        ];

        let statusHtml = '<option value="">Todos los Estados</option>';
        statuses.forEach(s => {
            if (s.count > 0 || dltFilterStatus === s.value) {
                statusHtml += `<option value="${s.value}" ${dltFilterStatus === s.value ? 'selected' : ''}>${s.label}</option>`;
            }
        });
        selectStatus.innerHTML = statusHtml;
        selectStatus.value = dltFilterStatus;
    }

    // Sync DOM select values explicitly
    selectMs.value = dltFilterMs;
    selectTopic.value = dltFilterTopic;
    selectType.value = dltFilterType;
}

// DLT Summary Cards counts from backend
function renderDltSummaryStats(pending = 0, success = 0, failed = 0, total = 0) {
    document.getElementById('lbl-dlt-stat-pending').textContent = pending;
    document.getElementById('lbl-dlt-stat-success').textContent = success;
    document.getElementById('lbl-dlt-stat-failed').textContent = failed;
    document.getElementById('lbl-dlt-stat-total').textContent = total;
}

function renderDltTable(totalItems, totalPages) {
    if (totalItems === undefined || totalItems === null) {
        totalItems = dltTotalItems;
    } else {
        dltTotalItems = totalItems;
    }
    if (totalPages === undefined || totalPages === null) {
        totalPages = dltTotalPages;
    } else {
        dltTotalPages = totalPages;
    }
    const tbody = document.getElementById('tbody-dlt');
    if (!tbody) return;
    const chkAll = document.getElementById('chk-select-all');
    if (chkAll) chkAll.checked = false;

    const lblSummary = document.getElementById('lbl-dlt-summary');
    if (lblSummary) {
        lblSummary.textContent = `Mostrando ${dltData.length} de ${totalItems} errores`;
    }

    // Ensure current page is valid in case items count decreased
    if (dltCurrentPage > totalPages && totalPages > 0) {
        dltCurrentPage = totalPages;
    }
    if (dltCurrentPage < 1) {
        dltCurrentPage = 1;
    }

    const paginatedDlt = dltData;

    tbody.innerHTML = '';

    if (paginatedDlt.length === 0) {
        tbody.innerHTML = `
            <tr>
                <td colspan="9">
                    <div class="empty-state">
                        <i data-lucide="terminal" style="width: 48px; height: 48px;"></i>
                        <p>No hay errores DLT que coincidan con los filtros.</p>
                    </div>
                </td>
            </tr>
        `;
        updateDltBulkBar();
        const paginatorContainer = document.getElementById('dlt-pagination');
        if (paginatorContainer) paginatorContainer.innerHTML = '';
        if (window.lucide) lucide.createIcons();
        return;
    }

    paginatedDlt.forEach(dlt => {
        const tr = document.createElement('tr');
        tr.id = `dlt-row-${dlt.dltId}`;

        let statusClass = 'badge-status-pending';
        let statusText = 'PENDING';

        if (dlt.reprocessedSuccessfully) {
            statusClass = 'badge-status-success';
            statusText = 'SUCCESS';
        } else if (dlt.lastReprocessResult === 'IN_PROGRESS') {
            statusClass = 'badge-status-inprogress';
            statusText = 'IN_PROGRESS';
        } else if (dlt.reprocessCount > 0) {
            statusClass = 'badge-status-failed';
            statusText = 'FAILED';
        }

        const retryWarning = dlt.reprocessCount >= 3 ? `<span class="badge-retry-warn" title="Alerta: Múltiples intentos fallidos">ALERT</span>` : '';
        const isSelected = selectedDltIds.has(dlt.dltId);

        if (expandedDltIds.has(dlt.dltId)) {
            tr.className = 'expanded-row-details';
        }

        tr.innerHTML = `
            <td>
                <label class="checkbox-container">
                    <input type="checkbox" class="tbody-chk-dlt" data-id="${dlt.dltId}" ${isSelected ? 'checked' : ''} onchange="toggleDltSelection(this, ${dlt.dltId})">
                    <span class="checkbox-custom"><i data-lucide="check"></i></span>
                </label>
            </td>
            <td style="padding-left: 0; padding-right: 0;"><strong style="color: var(--primary)">#${dlt.dltId}</strong></td>
            <td style="padding-left: 0; padding-right: 0;">${dlt.microservice || 'N/A'}</td>
            <td style="padding-left: 0; padding-right: 0;">${dlt.topic}</td>
            <td style="text-align: center;padding-left: 0; padding-right: 0;"><code style="font-size: 0.8rem; background: rgba(255,255,255,0.05); padding: 2px 4px; border-radius: 4px;">${dlt.controlSenseId || 'N/A'}</code></td>
            <td>
                <span style="color: #fda4af; background: rgba(225, 29, 72, 0.1); border: 1px solid rgba(225, 29, 72, 0.2); padding: 2px 6px; border-radius: 4px; font-size: 0.75rem; font-weight: 500; display: inline-block; max-width: 100%; word-break: break-all; overflow-wrap: anywhere; white-space: normal;">
                    ${shortenErrorType(dlt.errorType)}
                </span>
            </td>
            <td style="text-align: center; font-weight: 700;">
                ${dlt.reprocessCount} ${retryWarning}
            </td>
            <td style="padding-left: 0; padding-right: 0;">
                <span class="badge-status ${statusClass}">
                    ${statusText}
                </span>
            </td>
            <td style="padding-left: 0; padding-right: 0;">
                <div class="btn-action-group">
                    <button class="btn btn-secondary btn-sm btn-icon-only" onclick="toggleDltRowDetails(${dlt.dltId})" title="Inspeccionar">
                        <i data-lucide="info" style="width: 14px; height: 14px;"></i>
                    </button>
                    <button class="btn btn-primary btn-sm" onclick="triggerReprocessSingle(${dlt.dltId}, '${dlt.topic}', '${dlt.originalTypeHeaderId || ''}', this)" ${dlt.reprocessedSuccessfully ? 'disabled' : ''}>
                        <i data-lucide="play" style="width: 12px; height: 12px;"></i> Reprocesar
                    </button>
                </div>
            </td>
        `;

        tbody.appendChild(tr);

        if (expandedDltIds.has(dlt.dltId)) {
            renderDetailsRow(dlt.dltId, tr);
        }
    });

    const allChecked = paginatedDlt.every(d => selectedDltIds.has(d.dltId));
    if (chkAll) chkAll.checked = allChecked && paginatedDlt.length > 0;

    renderDltPagination(totalItems);
    updateDltBulkBar();
    if (window.lucide) lucide.createIcons();
}

// Render dynamic pagination controls for DLT table
function renderDltPagination(totalItems) {
    const container = document.getElementById('dlt-pagination');
    if (!container) return;

    if (totalItems === 0) {
        container.innerHTML = '';
        return;
    }

    const totalPages = Math.ceil(totalItems / dltPageSize);

    // Ensure current page is valid
    if (dltCurrentPage > totalPages) {
        dltCurrentPage = totalPages;
    }
    if (dltCurrentPage < 1) {
        dltCurrentPage = 1;
    }

    const startItem = (dltCurrentPage - 1) * dltPageSize + 1;
    const endItem = Math.min(dltCurrentPage * dltPageSize, totalItems);

    // Build Page Size selector HTML
    let pageSizeSelector = `
        <div class="pagination-size">
            <span style="font-size: 0.85rem; color: var(--text-muted);">Mostrar</span>
            <select id="select-dlt-page-size">
                <option value="10" ${dltPageSize === 10 ? 'selected' : ''}>10</option>
                <option value="25" ${dltPageSize === 25 ? 'selected' : ''}>25</option>
                <option value="50" ${dltPageSize === 50 ? 'selected' : ''}>50</option>
                <option value="100" ${dltPageSize === 100 ? 'selected' : ''}>100</option>
            </select>
            <span style="font-size: 0.85rem; color: var(--text-muted);">por página</span>
        </div>
    `;

    // Build Info text
    let infoText = `
        <div class="pagination-info">
            Mostrando <strong>${startItem}</strong> - <strong>${endItem}</strong> de <strong>${totalItems}</strong> errores
        </div>
    `;

    // Build Page controls HTML (First, Prev, Page numbers, Next, Last)
    let pageControls = `
        <div class="pagination-controls">
    `;

    // First and Prev buttons
    pageControls += `
        <button class="btn btn-secondary btn-sm btn-icon-only pagination-btn" ${dltCurrentPage === 1 ? 'disabled' : ''} onclick="changeDltPage(1)" title="Primera página">
            <i data-lucide="chevrons-left"></i>
        </button>
        <button class="btn btn-secondary btn-sm btn-icon-only pagination-btn" ${dltCurrentPage === 1 ? 'disabled' : ''} onclick="changeDltPage(${dltCurrentPage - 1})" title="Página anterior">
            <i data-lucide="chevron-left"></i>
        </button>
    `;

    // Calculate start and end page for visible page numbers (maximum 5 visible pages)
    let startPage = Math.max(1, dltCurrentPage - 2);
    let endPage = Math.min(totalPages, dltCurrentPage + 2);

    if (startPage === 1) {
        endPage = Math.min(totalPages, 5);
    }
    if (endPage === totalPages) {
        startPage = Math.max(1, totalPages - 4);
    }

    for (let i = startPage; i <= endPage; i++) {
        pageControls += `
            <button class="btn btn-sm ${i === dltCurrentPage ? 'btn-primary' : 'btn-secondary'} pagination-btn" style="min-width: 32px;" onclick="changeDltPage(${i})">
                ${i}
            </button>
        `;
    }

    // Next and Last buttons
    pageControls += `
        <button class="btn btn-secondary btn-sm btn-icon-only pagination-btn" ${dltCurrentPage === totalPages ? 'disabled' : ''} onclick="changeDltPage(${dltCurrentPage + 1})" title="Página siguiente">
            <i data-lucide="chevron-right"></i>
        </button>
        <button class="btn btn-secondary btn-sm btn-icon-only pagination-btn" ${dltCurrentPage === totalPages ? 'disabled' : ''} onclick="changeDltPage(${totalPages})" title="Última página">
            <i data-lucide="chevrons-right"></i>
        </button>
    `;

    pageControls += `</div>`;

    container.innerHTML = `
        <div class="pagination-wrapper">
            ${pageSizeSelector}
            ${infoText}
            ${pageControls}
        </div>
    `;

    // Add event listener to page size dropdown
    document.getElementById('select-dlt-page-size').addEventListener('change', (e) => {
        dltPageSize = parseInt(e.target.value);
        dltCurrentPage = 1;
        fetchDltList(false, false, false);
    });

    if (window.lucide) lucide.createIcons();
}

// Global callback for changing pagination page
window.changeDltPage = function (page) {
    dltCurrentPage = page;
    fetchDltList(false, false, false);
};

// Toggle checkbox selection state
window.toggleDltSelection = function (chkElement, dltId) {
    if (chkElement.checked) {
        selectedDltIds.add(dltId);
    } else {
        selectedDltIds.delete(dltId);
    }
    updateDltBulkBar();
};

// Show/hide bulk operations bar
function updateDltBulkBar() {
    const bulkBar = document.getElementById('bar-dlt-bulk');
    const lblCount = document.getElementById('lbl-selected-count');

    if (bulkBar && lblCount) {
        if (selectedDltIds.size > 0) {
            bulkBar.style.display = 'flex';
            lblCount.textContent = `${selectedDltIds.size} seleccionados`;
        } else {
            bulkBar.style.display = 'none';
        }
    }
}

// Toggle detail expansion row
window.toggleDltRowDetails = function (dltId) {
    const masterRow = document.getElementById(`dlt-row-${dltId}`);
    let detailsRow = document.getElementById(`dlt-details-row-${dltId}`);

    if (detailsRow) {
        detailsRow.remove();
        masterRow.classList.remove('expanded-row-details');
        expandedDltIds.delete(dltId);
        return;
    }

    expandedDltIds.add(dltId);
    masterRow.classList.add('expanded-row-details');
    renderDetailsRow(dltId, masterRow);
    if (window.lucide) lucide.createIcons();
};

// Helper to physically render detail rows in table DOM
function renderDetailsRow(dltId, masterRowElement) {
    const dlt = dltData.find(item => item.dltId === dltId);
    if (!dlt) return;

    const detailsRow = document.createElement('tr');
    detailsRow.id = `dlt-details-row-${dltId}`;
    detailsRow.className = 'expanded-row-details';

    let formattedPayload = dlt.originalValue;
    try {
        const parsed = JSON.parse(dlt.originalValue);
        formattedPayload = JSON.stringify(parsed, null, 4);
    } catch (e) { }

    detailsRow.innerHTML = `
        <td colspan="9">
            <div class="details-container">
                <div class="details-grid">
                    <div class="detail-block">
                        <label>Error Type Full Class</label>
                        <span style="font-size: 0.85rem; color: #f43f5e; font-weight: 500; word-break: break-all;">${dlt.errorType}</span>
                    </div>
                    <div class="detail-block">
                        <label>Historial de Reprocesamiento</label>
                        <span style="font-size: 0.85rem;">
                            Intentos: <strong>${dlt.reprocessCount}</strong> | 
                            Último intento: <strong>${dlt.lastReprocessedAt ? formatDatetime(dlt.lastReprocessedAt) : 'Ninguno'}</strong> | 
                            Resultado: <strong style="color: ${dlt.reprocessedSuccessfully ? 'var(--success)' : 'var(--danger)'}">${dlt.lastReprocessResult || 'Ninguno'}</strong>
                        </span>
                    </div>
                </div>
                <div class="detail-block">
                    <label>Mensaje de Excepción</label>
                    <div class="error-message-block">
                        ${dlt.errorMessage}
                    </div>
                </div>
                <div class="detail-block" style="position: relative; box-sizing: border-box; width: 100%;">
                    <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 6px;">
                        <label style="margin: 0;">Payload Original (JSON/Mensaje) - <span style="color: var(--primary);">Modificable para Reprocesar</span></label>
                        <div style="display: flex; gap: 8px;">
                            <button class="btn btn-secondary btn-sm" style="padding: 4px 8px; font-size: 0.75rem; border-radius: 4px; display: flex; align-items: center; gap: 4px;" onclick="copyTextToClipboard(this, document.getElementById('textarea-payload-${dltId}').value)" title="Copiar Payload">
                                <i data-lucide="copy" style="width: 12px; height: 12px;"></i> Copiar
                            </button>
                            <button class="btn btn-primary btn-sm" style="padding: 4px 8px; font-size: 0.75rem; border-radius: 4px; display: flex; align-items: center; gap: 4px;" onclick="reprocessDltWithModifiedPayload(${dltId}, this)" ${dlt.reprocessedSuccessfully ? 'disabled' : ''}>
                                <i data-lucide="play" style="width: 12px; height: 12px;"></i> Guardar y Reprocesar
                            </button>
                        </div>
                    </div>
                    <div class="payload-container" style="box-sizing: border-box; width: 100%; padding: 0; border: 1px solid var(--border-color); border-radius: 8px; overflow: hidden;">
                        <textarea id="textarea-payload-${dltId}" class="payload-editor-textarea" style="box-sizing: border-box; width: 100%; height: 250px; background: rgba(0, 0, 0, 0.25); color: #f1f5f9; font-family: 'Consolas', 'Courier New', monospace; font-size: 0.85rem; padding: 12px; border: none; outline: none; resize: vertical; line-height: 1.5; tab-size: 4;" spellcheck="false">${escapeHtml(formattedPayload)}</textarea>
                    </div>
                </div>
            </div>
        </td>
    `;

    masterRowElement.parentNode.insertBefore(detailsRow, masterRowElement.nextSibling);
}

// Navigation filter wrappers
window.filterDltByMs = function (msName) {
    dltFilterMs = msName;
    dltFilterTopic = '';
    dltFilterStatus = '';
    dltFilterType = '';
    dltFilterSearch = '';
    dltDataStale = false; // Prevent double fetch from tab click
    document.querySelector('.menu-item[data-target="view-dlt"]').click();
    dltCurrentPage = 1;
    fetchDltList(true, true, false);
};

window.filterDltByTopic = function (topicName, msName = '') {
    dltFilterMs = msName;
    dltFilterTopic = topicName;
    dltFilterStatus = '';
    dltFilterType = '';
    dltFilterSearch = '';
    dltDataStale = false; // Prevent double fetch from tab click
    document.querySelector('.menu-item[data-target="view-dlt"]').click();
    dltCurrentPage = 1;
    fetchDltList(true, true, false);
};

// Individual reprocess call
window.triggerReprocessSingle = async function (dltId, topicName, originalTypeHeaderId, btn) {
    const confirmed = await showConfirmModal(
        'Reprocesar Registro',
        `¿Estás seguro de que deseas reprogramar el reprocesamiento para el error DLT <strong>#${dltId}</strong>?`,
        'warning',
        null, null, false, 'Escriba aquí...', '', null, true, topicName, originalTypeHeaderId
    );
    if (!confirmed) return;

    toggleButtonLoading(btn, true);
    showToast('Enviando Reprocesamiento', `Procesando DLT error #${dltId}...`, 'info');
    logAction(`Enviando reprocesar DLT individual #${dltId}...`);

    const startTime = Date.now();
    const params = [];
    if (confirmed.targetTopicType) {
        params.push(`targetTopicType=${encodeURIComponent(confirmed.targetTopicType)}`);
    }
    if (confirmed.customHeaderType) {
        params.push(`customHeaderType=${encodeURIComponent(confirmed.customHeaderType)}`);
    }
    const queryString = params.length > 0 ? `?${params.join('&')}` : '';
    const url = `${API_BASE}/dlt/reprocess/${dltId}${queryString}`;
    fetch(url, { method: 'POST' })
        .then(res => res.json())
        .then(response => {
            const elapsed = Date.now() - startTime;
            const delay = Math.max(0, 400 - elapsed);
            setTimeout(() => {
                toggleButtonLoading(btn, false);
                if (response.success) {
                    showToast('Reproceso Iniciado', `Se ha solicitado el reprocesamiento del DLT #${dltId}.`, 'success');
                    logAction(`Solicitud de reproceso enviada para DLT #${dltId}.`);
                } else {
                    if (response.errorCode === 'ALREADY_REPROCESSED') {
                        showToast('Ya Reprocesado', response.message || `El DLT #${dltId} ya fue reprocesado con éxito.`, 'warning');
                        logAction(`DLT #${dltId} ya había sido reprocesado.`);
                    } else {
                        showToast('Error de Reproceso', response.message || `Error al procesar DLT #${dltId}`, 'error');
                        logAction(`Fallo al reprocesar DLT #${dltId}. Motivo: ${response.message || 'Error Desconocido'}`);
                    }
                }
                // Don't wait for SSE, refresh instantly to reflect locally
                const activeTab = document.querySelector('.menu-item.active');
                const isDltTabActive = activeTab && activeTab.getAttribute('data-target') === 'view-dlt';
                fetchGlobalMetrics();
                fetchTopics();
                if (isDltTabActive) {
                    fetchDltList(true, false, false, true); // silent = true
                } else {
                    dltDataStale = true;
                }
            }, delay);
        })
        .catch(err => {
            const elapsed = Date.now() - startTime;
            const delay = Math.max(0, 400 - elapsed);
            setTimeout(() => {
                toggleButtonLoading(btn, false);
                showToast('Error', 'No se pudo conectar con el servidor para iniciar el reprocesamiento.', 'error');
            }, delay);
        });
};

window.reprocessDltWithModifiedPayload = async function (dltId, btn) {
    const textarea = document.getElementById(`textarea-payload-${dltId}`);
    if (!textarea) return;
    const modifiedPayload = textarea.value.trim();

    if (!modifiedPayload) {
        showToast('Payload Requerido', 'El payload no puede estar vacío.', 'warning');
        return;
    }

    try {
        JSON.parse(modifiedPayload);
    } catch (e) {
        const confirmed = await showConfirmModal(
            'JSON Inválido',
            'El contenido ingresado no es un JSON válido. ¿Estás seguro de que deseas enviar el mensaje con este formato?',
            'warning',
            'Enviar de todos modos',
            'Cancelar'
        );
        if (!confirmed) return;
    }

    const confirmedReprocess = await showConfirmModal(
        'Reprocesar con Modificaciones',
        `¿Estás seguro de que deseas guardar los cambios en el payload y reprogramar el reprocesamiento para el error DLT <strong>#${dltId}</strong>?`,
        'warning'
    );
    if (!confirmedReprocess) return;

    toggleButtonLoading(btn, true);
    showToast('Enviando Reprocesamiento', `Procesando DLT #${dltId} con payload modificado...`, 'info');
    logAction(`Enviando reprocesar DLT #${dltId} con payload modificado.`);

    const startTime = Date.now();
    fetch(`${API_BASE}/dlt/reprocess/${dltId}`, {
        method: 'POST',
        headers: { 'Content-Type': 'text/plain' },
        body: modifiedPayload
    })
        .then(res => res.json())
        .then(response => {
            const elapsed = Date.now() - startTime;
            const delay = Math.max(0, 400 - elapsed);
            setTimeout(() => {
                toggleButtonLoading(btn, false);
                if (response.success) {
                    showToast('Reproceso Iniciado', `Se ha solicitado el reprocesamiento con éxito.`, 'success');
                    logAction(`Solicitud de reproceso enviada para DLT #${dltId} con payload modificado.`);
                } else {
                    showToast('Error de Reproceso', response.message || `Error al procesar DLT #${dltId}`, 'error');
                    logAction(`Fallo al reprocesar DLT #${dltId} con payload modificado. Motivo: ${response.message || 'Error Desconocido'}`);
                }

                fetchGlobalMetrics();
                fetchTopics();
                const activeTab = document.querySelector('.menu-item.active');
                const isDltTabActive = activeTab && activeTab.getAttribute('data-target') === 'view-dlt';
                if (isDltTabActive) {
                    fetchDltList(true, false, false, true); // silent = true
                } else {
                    dltDataStale = true;
                }
            }, delay);
        })
        .catch(err => {
            const elapsed = Date.now() - startTime;
            const delay = Math.max(0, 400 - elapsed);
            setTimeout(() => {
                toggleButtonLoading(btn, false);
                showToast('Error', 'No se pudo conectar con el servidor para iniciar el reprocesamiento.', 'error');
            }, delay);
        });
};

window.triggerReprocessMS = async function (msName, btn) {
    toggleButtonLoading(btn, true, 'Analizando...');
    try {
        const params = new URLSearchParams({
            page: 0,
            size: 1000000,
            microservice: msName,
            microserviceMode: 'INCLUDE',
            loadFilters: false,
            loadDistinct: false
        });

        const response = await fetch(`${API_BASE}/dlt/list?${params.toString()}`);
        if (!response.ok) throw new Error('API list query error');
        const json = await response.json();
        const allItems = json.data?.items || [];

        // Filtrar solo los no exitosos
        const nonSuccessfulItems = allItems.filter(item => !item.reprocessedSuccessfully);

        if (nonSuccessfulItems.length === 0) {
            showToast('Información', 'No hay errores DLT no exitosos para reprocesar.', 'info');
            toggleButtonLoading(btn, false);
            return;
        }

        // Agrupar con y sin cabecera
        const itemsWithHeader = nonSuccessfulItems.filter(item => item.originalTypeHeaderId && item.originalTypeHeaderId.trim() !== "");
        const itemsWithoutHeader = nonSuccessfulItems.filter(item => !item.originalTypeHeaderId || !item.originalTypeHeaderId.trim());

        const uniqueTopics = Array.from(new Set(nonSuccessfulItems.map(item => item.topic)));
        let confirmed = null;

        if (uniqueTopics.length === 1) {
            // Caso Tópico Único: Todos pertenecen al mismo tópico
            const topicName = uniqueTopics[0];
            const commonHeader = itemsWithHeader.length > 0 ? itemsWithHeader[0].originalTypeHeaderId : '';

            confirmed = await showConfirmModal(
                'Reprocesar Microservicio',
                `¿Estás seguro de que deseas reprogramar el reprocesamiento de los errores DLT no exitosos del microservicio <strong>${msName}</strong> para el tópico <strong>${topicName}</strong>?<br/>Podrás cambiar el tópico por el sufijo que corresponda e ingresar la cabecera única.`,
                'warning',
                null, null, false, 'Escriba aquí...', '', null, true, topicName, commonHeader,
                { sendCount: itemsWithHeader.length, noHeaderIds: itemsWithoutHeader.map(i => i.dltId) }
            );
        } else {
            // Caso Múltiples Tópicos
            confirmed = await showConfirmModal(
                'Reprocesar Microservicio',
                `¿Estás seguro de que deseas reprogramar el reprocesamiento de los errores DLT no exitosos del microservicio <strong>${msName}</strong> de <strong>${uniqueTopics.length}</strong> tópicos diferentes?<br/>Los mensajes se enviarán a sus respectivos tópicos de origen usando sus cabeceras correspondientes de manera interna.`,
                'warning',
                null, null, false, 'Escriba aquí...', '', null, false, null, null,
                { sendCount: itemsWithHeader.length, noHeaderIds: itemsWithoutHeader.map(i => i.dltId) }
            );
        }

        if (confirmed) {
            const targetIds = (confirmed.customHeaderType && confirmed.customHeaderType.trim() !== "")
                ? nonSuccessfulItems.map(item => item.dltId)
                : itemsWithHeader.map(item => item.dltId);
            reprocessBatch({
                type: 'IDS',
                ids: targetIds,
                targetTopicType: confirmed.targetTopicType || null,
                customHeaderType: confirmed.customHeaderType || null
            }, btn);
        } else {
            toggleButtonLoading(btn, false);
        }

    } catch (error) {
        console.error('Error al analizar lote de errores DLT:', error);
        showToast('Error', 'No se pudieron recuperar o analizar los errores DLT.', 'error');
        toggleButtonLoading(btn, false);
    }
};

window.triggerReprocessTopic = async function (topicName, btn) {
    toggleButtonLoading(btn, true, 'Analizando...');
    try {
        const params = new URLSearchParams({
            page: 0,
            size: 1000000,
            topic: topicName,
            topicMode: 'INCLUDE',
            loadFilters: false,
            loadDistinct: false
        });

        const response = await fetch(`${API_BASE}/dlt/list?${params.toString()}`);
        if (!response.ok) throw new Error('API list query error');
        const json = await response.json();
        const allItems = json.data?.items || [];

        // Filtrar solo los no exitosos
        const nonSuccessfulItems = allItems.filter(item => !item.reprocessedSuccessfully);

        if (nonSuccessfulItems.length === 0) {
            showToast('Información', 'No hay errores DLT no exitosos para reprocesar.', 'info');
            toggleButtonLoading(btn, false);
            return;
        }

        // Agrupar con y sin cabecera
        const itemsWithHeader = nonSuccessfulItems.filter(item => item.originalTypeHeaderId && item.originalTypeHeaderId.trim() !== "");
        const itemsWithoutHeader = nonSuccessfulItems.filter(item => !item.originalTypeHeaderId || !item.originalTypeHeaderId.trim());

        const uniqueTopics = Array.from(new Set(nonSuccessfulItems.map(item => item.topic)));
        let confirmed = null;

        if (uniqueTopics.length === 1) {
            // Caso Tópico Único
            const commonHeader = itemsWithHeader.length > 0 ? itemsWithHeader[0].originalTypeHeaderId : '';

            confirmed = await showConfirmModal(
                'Reprocesar Topic',
                `¿Estás seguro de que deseas reprogramar el reprocesamiento de los errores DLT no exitosos para el topic <strong>${topicName}</strong>?<br/>Podrás cambiar el tópico por el sufijo que corresponda e ingresar la cabecera única.`,
                'warning',
                null, null, false, 'Escriba aquí...', '', null, true, topicName, commonHeader,
                { sendCount: itemsWithHeader.length, noHeaderIds: itemsWithoutHeader.map(i => i.dltId) }
            );
        } else {
            // Por consistencia
            confirmed = await showConfirmModal(
                'Reprocesar Topic',
                `¿Estás seguro de que deseas reprogramar el reprocesamiento de los errores DLT no exitosos para el topic <strong>${topicName}</strong>?<br/>Los mensajes se enviarán usando sus cabeceras correspondientes.`,
                'warning',
                null, null, false, 'Escriba aquí...', '', null, false, null, null,
                { sendCount: itemsWithHeader.length, noHeaderIds: itemsWithoutHeader.map(i => i.dltId) }
            );
        }

        if (confirmed) {
            const targetIds = (confirmed.customHeaderType && confirmed.customHeaderType.trim() !== "")
                ? nonSuccessfulItems.map(item => item.dltId)
                : itemsWithHeader.map(item => item.dltId);
            reprocessBatch({
                type: 'IDS',
                ids: targetIds,
                targetTopicType: confirmed.targetTopicType || null,
                customHeaderType: confirmed.customHeaderType || null
            }, btn);
        } else {
            toggleButtonLoading(btn, false);
        }

    } catch (error) {
        console.error('Error al analizar lote de errores DLT:', error);
        showToast('Error', 'No se pudieron recuperar o analizar los errores DLT.', 'error');
        toggleButtonLoading(btn, false);
    }
};

// Reprocess dynamic batch executor
function reprocessBatch(requestPayload, btn) {
    toggleButtonLoading(btn, true);
    showToast('Enviando Solicitud', `Iniciando reprocesamiento de tipo: ${requestPayload.type}...`, 'info');
    logAction(`Iniciando lote de reproceso - Tipo: ${requestPayload.type} ${requestPayload.name || ''}`);

    const startTime = Date.now();
    fetch(`${API_BASE}/dlt/reprocess/batch`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(requestPayload)
    })
        .then(res => res.json())
        .then(response => {
            const elapsed = Date.now() - startTime;
            const delay = Math.max(0, 400 - elapsed);
            setTimeout(() => {
                toggleButtonLoading(btn, false);
                if (response.success && response.data) {
                    const result = response.data;
                    const toastTitle = requestPayload.type === 'MICROSERVICE' ? 'Lote enviado con éxito a reprocesar' : 'Lote Completado';
                    showToast(toastTitle, `Total: ${result.total} | Éxito: ${result.successCount} | Fallidos: ${result.failedCount}`, 'success');
                    logAction(`Lote completado. Éxitos: ${result.successCount}, Fallidos: ${result.failedCount} de un total de ${result.total}.`);

                    if (requestPayload.type === 'IDS') {
                        selectedDltIds.clear();
                    }
                } else {
                    showToast('Fallo', response.message || 'Error al ejecutar reprocesamiento en lote', 'error');
                }
                // Don't wait for SSE, refresh instantly to reflect locally
                const activeTab = document.querySelector('.menu-item.active');
                const isDltTabActive = activeTab && activeTab.getAttribute('data-target') === 'view-dlt';
                fetchGlobalMetrics();
                fetchTopics();
                if (isDltTabActive) {
                    fetchDltList(true, false, false, true); // silent = true
                } else {
                    dltDataStale = true;
                }
            }, delay);
        })
        .catch(err => {
            const elapsed = Date.now() - startTime;
            const delay = Math.max(0, 400 - elapsed);
            setTimeout(() => {
                toggleButtonLoading(btn, false);
                showToast('Error de Conexión', 'No se pudo comunicar con la API de reprocesamiento en lote.', 'error');
            }, delay);
        });
}

// File download helper
function downloadFile(content, fileName, contentType) {
    const a = document.createElement("a");
    const file = new Blob([content], { type: contentType });
    a.href = URL.createObjectURL(file);
    a.download = fileName;
    a.click();
    URL.revokeObjectURL(a.href);
}

// Float notification Toast helper
function showToast(title, message, type = 'info') {
    const wrapper = document.getElementById('toast-wrapper');
    if (!wrapper) return;
    const toast = document.createElement('div');
    toast.className = `toast toast-${type}`;

    let iconName = 'info';
    if (type === 'success') iconName = 'check-circle-2';
    if (type === 'warning') iconName = 'alert-circle';
    if (type === 'error') iconName = 'x-circle';

    toast.innerHTML = `
        <i data-lucide="${iconName}"></i>
        <div class="toast-content">
            <div class="toast-title">${title}</div>
            <div class="toast-message">${message}</div>
        </div>
        <div class="toast-close"><i data-lucide="x"></i></div>
    `;

    wrapper.appendChild(toast);
    if (window.lucide) lucide.createIcons();

    setTimeout(() => toast.classList.add('show'), 10);

    toast.querySelector('.toast-close').addEventListener('click', () => {
        toast.classList.remove('show');
        setTimeout(() => toast.remove(), 300);
    });

    const autoCloseTimeout = setTimeout(() => {
        if (toast.parentNode) {
            toast.classList.remove('show');
            setTimeout(() => toast.remove(), 300);
        }
    }, 6000);

    return {
        element: toast,
        close: () => {
            clearTimeout(autoCloseTimeout);
            if (toast.parentNode) {
                toast.classList.remove('show');
                setTimeout(() => toast.remove(), 300);
            }
        }
    };
}

// Background export helper with 2-second threshold loading indicator
async function performExport(exportFn, typeName) {
    let loaderToast = null;
    let isFinished = false;

    const timeoutId = setTimeout(() => {
        if (!isFinished) {
            loaderToast = showToast('Exportación en Proceso', `Generando archivo de exportación ${typeName} en segundo plano...`, 'info');
            if (loaderToast && loaderToast.element) {
                const icon = loaderToast.element.querySelector('i');
                if (icon) {
                    icon.setAttribute('data-lucide', 'loader-2');
                    icon.classList.add('spin');
                    if (window.lucide) window.lucide.createIcons();
                }
            }
        }
    }, 2000);

    try {
        await exportFn();
    } finally {
        isFinished = true;
        clearTimeout(timeoutId);
        if (loaderToast) {
            loaderToast.close();
        }
    }
}

// Copy text clipboard helper
window.copyTextToClipboard = function (btnElement, text) {
    navigator.clipboard.writeText(text).then(() => {
        const prevHtml = btnElement.innerHTML;
        btnElement.innerHTML = '<i data-lucide="check" style="width: 14px; height: 14px; color: var(--success);"></i>';
        if (window.lucide) lucide.createIcons();
        showToast('Copiado', 'Payload copiado al portapapeles.', 'info');

        setTimeout(() => {
            btnElement.innerHTML = prevHtml;
            if (window.lucide) lucide.createIcons();
        }, 1500);
    }).catch(err => {
        showToast('Error', 'No se pudo copiar el texto.', 'error');
    });
};

// Utility formatters & sanitizers
function formatNum(num) {
    return (num || 0).toLocaleString();
}

function parseDate(dateVal) {
    if (!dateVal) return null;
    if (dateVal instanceof Date) return dateVal;
    let d = dateVal;
    if (typeof d === 'string') {
        if (d.includes('T') && !d.endsWith('Z') && !d.includes('+') && !d.match(/-\d{2}:\d{2}$/)) {
            d = d + 'Z';
        }
    }
    return new Date(d);
}

function formatDatetime(dtString) {
    try {
        const date = parseDate(dtString);
        if (!date || isNaN(date.getTime())) return dtString;
        return date.toLocaleString();
    } catch (e) {
        return dtString;
    }
}

function shortenErrorType(type) {
    if (!type) return 'Error';
    const parts = type.split('.');
    return parts[parts.length - 1];
}

// HTML escaping to prevent script injection in raw values
function escapeHtml(text) {
    if (!text) return '';
    return text
        .replace(/&/g, "&amp;")
        .replace(/</g, "&lt;")
        .replace(/>/g, "&gt;")
        .replace(/"/g, "&quot;")
        .replace(/'/g, "&#039;");
}

// Debounce helper to limit function execution rate
function debounce(func, wait) {
    let timeout;
    return function (...args) {
        clearTimeout(timeout);
        timeout = setTimeout(() => func.apply(this, args), wait);
    };
}

// Level selection and live processing helpers
function initLevelFlowControls() {
    const btnAddLevel = document.getElementById('btn-add-level');
    const inputNewLevel = document.getElementById('input-new-level');
    const selectLevelFlow = document.getElementById('select-level-flow');
    const btnClearHistory = document.getElementById('btn-clear-level-history');
    const btnEditLevel = document.getElementById('btn-edit-level');

    if (btnAddLevel && inputNewLevel && selectLevelFlow) {
        inputNewLevel.addEventListener('keypress', (e) => {
            if (e.key === 'Enter') {
                e.preventDefault();
                btnAddLevel.click();
            }
        });

        btnAddLevel.addEventListener('click', async () => {
            const val = inputNewLevel.value.trim();
            if (!val) {
                showToast('Campo Vacío', 'Escriba un nombre para el nivel.', 'warning');
                return;
            }

            if (activeLevelRun && (activeLevelRun.status === 'PROCESANDO' || activeLevelRun.status === 'PAUSADO')) {
                showConfirmModal(
                    'Operación no Permitida',
                    `Existe un nivel activo en proceso o pausa ("${activeLevelRun.versionName}"). Para agregar o cambiar a otro nivel, primero debes terminar la ejecución actual.`,
                    'warning',
                    'Aceptar',
                    null,
                    false
                );
                return;
            }

            try {
                const response = await fetch(`${API_BASE}/levels`, {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ name: val })
                });
                const result = await response.json();
                if (response.ok && result.success) {
                    showToast('Nivel Creado', `Se ha creado el nivel "${val}" en la base de datos.`, 'success');
                    inputNewLevel.value = '';
                    await loadLevels(val);
                } else {
                    if (result.errorCode === 'DUPLICATE_LEVEL') {
                        showToast('Nivel Existente', `El nivel "${val}" ya existe. Seleccionándolo.`, 'warning');
                        inputNewLevel.value = '';
                        await loadLevels(val);
                    } else {
                        showToast('Error', result.message || 'No se pudo crear el nivel.', 'error');
                    }
                }
            } catch (err) {
                console.error("Error creating level:", err);
                showToast('Error', 'No se pudo comunicar con el servidor para crear el nivel.', 'error');
            }
        });
    }

    if (selectLevelFlow) {
        selectLevelFlow.addEventListener('change', (e) => {
            const val = e.target.value;
            if (val) {
                if (activeLevelRun && (activeLevelRun.status === 'PROCESANDO' || activeLevelRun.status === 'PAUSADO') && activeLevelRun.level !== val) {
                    showConfirmModal(
                        'Operación no Permitida',
                        `Existe un nivel activo en proceso o pausa ("${activeLevelRun.versionName}"). Para comenzar con otro nivel, primero debes terminar la ejecución actual.`,
                        'warning',
                        'Aceptar',
                        null,
                        false
                    );
                    // Restore select to active level
                    selectLevelFlow.value = activeLevelRun.level;
                    return;
                }
                logAction(`Nivel "${val}" seleccionado. Presione "Conectar" para iniciar.`);
            }
        });
    }

    if (btnEditLevel && selectLevelFlow) {
        btnEditLevel.addEventListener('click', async () => {
            const selectedOpt = selectLevelFlow.options[selectLevelFlow.selectedIndex];
            if (!selectedOpt || !selectedOpt.value) {
                showToast('Selección Requerida', 'Seleccione un nivel para editar.', 'warning');
                return;
            }
            const selectedVal = selectedOpt.value;
            const selectedId = selectedOpt.getAttribute('data-id');

            if (activeLevelRun && activeLevelRun.level === selectedVal) {
                showToast('Nivel Activo', 'No se puede editar un nivel que está siendo procesado actualmente.', 'warning');
                return;
            }

            const newName = await showConfirmModal(
                'Editar Nombre del Nivel',
                `Modificar el nombre para "${selectedVal}". Nota: Esto actualizará también todo el historial de este nivel.`,
                'info',
                'Guardar',
                'Cancelar',
                true,
                'Nuevo nombre del nivel...',
                selectedVal
            );

            if (newName !== false && newName !== null) {
                const trimmedNewName = String(newName).trim();
                if (!trimmedNewName) {
                    showToast('Campo Vacío', 'El nombre del nivel no puede estar vacío.', 'warning');
                    return;
                }
                if (trimmedNewName === selectedVal) {
                    return; // No change
                }

                try {
                    const response = await fetch(`${API_BASE}/levels/${selectedId}`, {
                        method: 'PUT',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify({ name: trimmedNewName })
                    });
                    const result = await response.json();
                    if (response.ok && result.success) {
                        showToast('Nivel Actualizado', `Nivel renombrado a "${trimmedNewName}".`, 'success');
                        logAction(`Nivel renombrado de "${selectedVal}" a "${trimmedNewName}".`);
                        await loadLevels(trimmedNewName);
                        await loadLevelRuns();
                    } else {
                        showToast('Error', result.message || 'No se pudo renombrar el nivel.', 'error');
                    }
                } catch (err) {
                    console.error("Error renaming level:", err);
                    showToast('Error', 'No se pudo comunicar con el servidor.', 'error');
                }
            }
        });
    }

    if (btnClearHistory) {
        btnClearHistory.addEventListener('click', async () => {
            const confirmed = await showConfirmModal(
                'Limpiar Historial',
                '¿Estás seguro de que deseas eliminar todo el historial de procesamiento por niveles?',
                'danger'
            );
            if (confirmed) {
                try {
                    await fetch(`${API_BASE}/level-runs`, { method: 'DELETE' });
                } catch (err) {
                    console.error("Failed to delete history on server:", err);
                }
                levelRuns = [];
                clearLevelRunsLocalStorage();
                const sidebarTab = document.getElementById('menu-item-level-summary-container');
                if (sidebarTab) sidebarTab.style.display = 'none';

                // If we are currently viewing this tab, go back to dashboard
                const activeTab = document.querySelector('.menu-item.active');
                if (activeTab && activeTab.getAttribute('data-target') === 'view-level-summary') {
                    const dashboardMenuItem = document.querySelector('.menu-item[data-target="view-dashboard"]');
                    if (dashboardMenuItem) dashboardMenuItem.click();
                }

                renderLevelSummaryTable();
                showToast('Historial Limpiado', 'Se ha eliminado el historial por niveles.', 'success');
            }
        });
    }

    // Bind level summary table sorting headers
    const levelHeaders = document.querySelectorAll('#view-level-summary th.sortable');
    levelHeaders.forEach(th => {
        th.addEventListener('click', () => {
            const key = th.getAttribute('data-sort-key');
            if (levelRunsSortKey === key) {
                levelRunsSortDir = levelRunsSortDir === 'asc' ? 'desc' : 'asc';
            } else {
                levelRunsSortKey = key;
                levelRunsSortDir = 'asc';
            }
            renderLevelSummaryTable();
        });
    });

    // Render initially
    renderLevelSummaryTable();
    updateLiveInfoPanel();
}

function startActiveLevelTimer() {
    if (activeLevelIntervalId) clearInterval(activeLevelIntervalId);
    lastLevelTimerTick = Date.now();
    activeLevelIntervalId = setInterval(() => {
        if (activeLevelRun && activeLevelRun.status === 'PROCESANDO') {
            const now = Date.now();
            const elapsedMs = now - lastLevelTimerTick;
            const deltaSecs = Math.floor(elapsedMs / 1000);

            if (deltaSecs >= 1) {
                activeLevelRun.duration = (activeLevelRun.duration || 0) + deltaSecs;
                lastLevelTimerTick += deltaSecs * 1000;
                activeLevelRun.lastUpdated = new Date().toISOString();
                const elapsed = activeLevelRun.duration;

                // Update live panel
                const durationEl = document.getElementById('txt-live-duration');
                if (durationEl) {
                    durationEl.textContent = formatDurationSecs(elapsed);
                }

                // Dynamically update real duration color class based on message age
                const liveRealDuration = document.getElementById('txt-live-real-duration');
                const msRealDurSpans = document.querySelectorAll('.ms-real-duration-value');
                let realDurationClass = 'live-info-val text-success';
                let msDurationColorVal = 'var(--success)';

                if (globalMetricsData && globalMetricsData.lastMessageTimestamp) {
                    const offset = (globalMetricsData && globalMetricsData.timestamp) ? (globalMetricsData.timestamp - Date.now()) : 0;
                    const timeSinceLastMsg = (Date.now() + offset) - globalMetricsData.lastMessageTimestamp;
                    if (timeSinceLastMsg <= 5000) {
                        realDurationClass = 'live-info-val text-warning';
                        msDurationColorVal = 'var(--warning)';
                    }
                }

                if (liveRealDuration) {
                    liveRealDuration.className = realDurationClass;
                }
                msRealDurSpans.forEach(span => {
                    span.style.color = msDurationColorVal;
                });


                // Update table cell in level summary if it is currently displayed
                const tableRowDurationCell = document.getElementById(`duration-val-${activeLevelRun.id}`);
                if (tableRowDurationCell) {
                    tableRowDurationCell.textContent = formatDurationSecs(elapsed);
                }

                // Update details chart row in real-time if it is expanded
                if (expandedLevelRunIds.has(activeLevelRun.id)) {
                    const masterRow = document.getElementById(`level-run-row-${activeLevelRun.id}`);
                    if (masterRow) {
                        renderLevelRunDetailsRow(activeLevelRun.id, masterRow);
                    }
                }

                // Sync with localStorage periodically
                localStorage.setItem('levelRuns', JSON.stringify(levelRuns));

                // Sync specific run duration to LocalStorage to prevent reload loss
                localStorage.setItem(`run_duration_${activeLevelRun.id}`, activeLevelRun.duration);

                // Sync with database every 5 seconds for persistence
                if (activeLevelRun.duration % 5 === 0) {
                    saveLevelRunToDb(activeLevelRun);
                }
            }
        }
    }, 1000);
}

function reopenLevelRun(runToReopen) {
    logAction(`Reabriendo emisión de datos para ${runToReopen.versionName}...`);

    // If there is an active level run already, stop it first as PAUSADO instead of DESCONECTADO
    if (activeLevelRun) {
        if (activeLevelRun.status === 'PROCESANDO') {
            activeLevelRun.pausedTime = new Date().toISOString();
            activeLevelRun.lastUpdated = new Date().toISOString();
        }
        stopActiveLevelRun('PAUSADO');
    }

    // Set active run to this past run
    activeLevelRun = runToReopen;
    activeLevelRun.status = 'PROCESANDO';
    activeLevelRun.endTime = null;
    activeLevelRun.pausedTime = null;
    activeLevelRun.lastUpdated = new Date().toISOString();

    // Default missing metrics values to 0 for compatibility
    activeLevelRun.totalReceived = activeLevelRun.totalReceived || 0;
    activeLevelRun.totalSuccess = activeLevelRun.totalSuccess || 0;
    activeLevelRun.totalDlt = activeLevelRun.totalDlt || 0;

    // Save state
    localStorage.setItem('levelRuns', JSON.stringify(levelRuns));
    saveLevelRunToDb(activeLevelRun);

    // Connect SSE
    connectSSE();

    // Show sidebar tab
    const sidebarTab = document.getElementById('menu-item-level-summary-container');
    if (sidebarTab) {
        sidebarTab.style.display = 'block';
    }

    // Render tables and panels
    renderLevelSummaryTable();
    updateLiveInfoPanel();

    // Start live duration counter
    startActiveLevelTimer();

    showToast('Emisión Reabierta', `Continuando: ${runToReopen.versionName}`, 'success');
}

function triggerLevelSelectionConfirmation(levelName) {
    // If they selected the currently active level, do nothing
    if (activeLevelRun && activeLevelRun.level === levelName) {
        return;
    }

    const pastRuns = levelRuns.filter(r => r.level === levelName);
    if (pastRuns.length > 0) {
        showConfirmModal(
            'Nivel Ya Procesado',
            `Se está seleccionando un nivel ya procesado: "${levelName}". ¿Deseas reabrir la última versión ("${pastRuns[0].versionName}") para continuar desde donde se quedó, o crear un nuevo bloque asociado al mismo?`,
            'warning',
            'Reabrir y Continuar',
            'Crear Nuevo Bloque',
            false,
            '',
            '',
            'Cancelar'
        ).then((confirmed) => {
            if (confirmed === 'cancel') {
                logAction("Selección de nivel cancelada.");
                return;
            }
            if (confirmed) {
                reopenLevelRun(pastRuns[0]);
            } else {
                startLevelEmission(levelName);
            }
        });
    } else {
        let confirmMessage = `Está a punto de iniciar una emisión de datos con el nivel seleccionado: "${levelName}". ¿Está de acuerdo y seguro de hacerlo?`;

        const hasExistingData = globalMetricsData && (
            (globalMetricsData.totalMsgReceived || 0) > 0 ||
            (globalMetricsData.totalMsgSuccessfully || 0) > 0 ||
            (globalMetricsData.totalMsgDLQRemaining || 0) > 0 ||
            (globalMetricsData.totalMsgDLQ || 0) > 0
        );

        if (hasExistingData) {
            confirmMessage += `<br><br><strong style="color: var(--danger);">⚠️ ADVERTENCIA:</strong> Se detectaron métricas previas activas en la consola (Mensajes Recibidos: ${formatNum(globalMetricsData.totalMsgReceived || 0)}). Se recomienda realizar un <strong>Reset</strong> antes de iniciar el nuevo nivel para evitar que los porcentajes y contadores se distorsionen.`;
        }

        showConfirmModal(
            'Confirmar Emisión de Datos',
            confirmMessage,
            'info',
            'Empezar',
            'Cancelar'
        ).then((confirmed) => {
            if (confirmed) {
                startLevelEmission(levelName);
            } else {
                logAction("Emisión de datos cancelada por el usuario.");
            }
        });
    }
}

async function startLevelEmission(levelName) {
    logAction(`Iniciando emisión de datos para ${levelName}...`);

    // If there is an active level run already, stop it first as PAUSADO instead of DESCONECTADO
    if (activeLevelRun) {
        if (activeLevelRun.status === 'PROCESANDO') {
            activeLevelRun.pausedTime = new Date().toISOString();
            activeLevelRun.lastUpdated = new Date().toISOString();
        }
        stopActiveLevelRun('PAUSADO');
    }

    // Calculate version name based on all runs sharing the same base level name
    const baseLevelName = levelName.replace(/\s\(Versión\s\d+\)$/i, '');
    const pastRuns = levelRuns.filter(r => r.level.replace(/\s\(Versión\s\d+\)$/i, '') === baseLevelName);
    const versionName = pastRuns.length === 0 ? baseLevelName : `${baseLevelName} (Versión ${pastRuns.length + 1})`;

    // If it's a new version/block of an existing level, save it as a new level option in the database
    let levelToSave = levelName;
    if (versionName !== levelName) {
        try {
            const levelResponse = await fetch(`${API_BASE}/levels`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ name: versionName })
            });
            if (levelResponse.ok) {
                levelToSave = versionName;
                await loadLevels(versionName);
            }
        } catch (err) {
            console.error("Error creating new level version in database:", err);
        }
    }

    // Connect SSE
    connectSSE();

    // Create new run
    const startTime = new Date();
    const filterEl = document.getElementById('select-duration-filter');
    const topicFilter = filterEl ? filterEl.value : 'TODOS';
    activeLevelRun = {
        id: Date.now(),
        level: levelToSave,
        versionName: versionName,
        startTime: startTime.toISOString(),
        endTime: null,
        duration: 0,
        status: 'PROCESANDO',
        lastUpdated: startTime.toISOString(),
        totalReceived: globalMetricsData ? (globalMetricsData.totalMsgReceived || 0) : 0,
        totalSuccess: globalMetricsData ? (globalMetricsData.totalMsgSuccessfully || 0) : 0,
        totalDlt: globalMetricsData ? (globalMetricsData.totalMsgDLQRemaining || 0) : 0,
        topicFilter: topicFilter,
        realEndTime: null,
        realDuration: 0
    };

    levelRuns.unshift(activeLevelRun);
    localStorage.setItem('levelRuns', JSON.stringify(levelRuns));
    saveLevelRunToDb(activeLevelRun);

    // Show sidebar tab
    const sidebarTab = document.getElementById('menu-item-level-summary-container');
    if (sidebarTab) {
        sidebarTab.style.display = 'block';
    }

    // Render tables and panels
    renderLevelSummaryTable();
    updateLiveInfoPanel();

    // Start live duration counter
    startActiveLevelTimer();

    showToast('Emisión Iniciada', `Procesando: ${versionName}`, 'success');
}

function stopActiveLevelRun(finalStatus = 'COMPLETADO') {
    if (activeLevelIntervalId) {
        clearInterval(activeLevelIntervalId);
        activeLevelIntervalId = null;
    }

    if (activeLevelRun) {
        activeLevelRun.endTime = activeLevelRun.pausedTime || new Date().toISOString();
        activeLevelRun.status = finalStatus;
        activeLevelRun.lastUpdated = new Date().toISOString();

        // Save state
        localStorage.setItem('levelRuns', JSON.stringify(levelRuns));
        saveLevelRunToDb(activeLevelRun);

        logAction(`Monitoreo finalizado para ${activeLevelRun.versionName}. Estado: ${finalStatus}`);
        activeLevelRun = null;
    }

    updateLiveInfoPanel();
    renderLevelSummaryTable();
}

function formatDurationSecs(seconds) {
    if (seconds < 60) return `${seconds}s`;
    const mins = Math.floor(seconds / 60);
    const secs = seconds % 60;
    return `${mins}m ${secs}s`;
}

function updateLiveInfoPanel() {
    const liveInfoPanel = document.getElementById('selected-level-live-info');
    const liveStatus = document.getElementById('txt-live-status');
    const liveLevelName = document.getElementById('txt-live-level-name');
    const liveStartTime = document.getElementById('txt-live-start-time');
    const liveDuration = document.getElementById('txt-live-duration');
    const liveRealDuration = document.getElementById('txt-live-real-duration');
    const liveReceived = document.getElementById('txt-live-received');
    const liveSuccess = document.getElementById('txt-live-success');
    const liveDlt = document.getElementById('txt-live-dlt');

    const filterEl = document.getElementById('select-duration-filter');
    if (filterEl) {
        if (activeLevelRun) {
            filterEl.disabled = true;
            filterEl.value = activeLevelRun.topicFilter || 'TODOS';
        } else {
            filterEl.disabled = false;
        }
    }

    if (!liveInfoPanel) return;

    if (activeLevelRun) {
        liveInfoPanel.style.display = 'flex';
        if (liveStatus) {
            liveStatus.textContent = activeLevelRun.status;
            liveStatus.className = 'live-info-val text-warning';
        }
        if (liveLevelName) liveLevelName.textContent = activeLevelRun.versionName;
        if (liveStartTime) {
            const date = parseDate(activeLevelRun.startTime);
            liveStartTime.textContent = date.toTimeString().split(' ')[0];
        }
        if (liveDuration) liveDuration.textContent = formatDurationSecs(activeLevelRun.duration);

        let isRealDurationActive = false;
        if (activeLevelRun.status === 'PROCESANDO' && globalMetricsData && globalMetricsData.lastMessageTimestamp) {
            const offset = (globalMetricsData && globalMetricsData.timestamp) ? (globalMetricsData.timestamp - Date.now()) : 0;
            const timeSinceLastMsg = (Date.now() + offset) - globalMetricsData.lastMessageTimestamp;
            if (timeSinceLastMsg <= 5000) {
                isRealDurationActive = true;
            }
        }

        if (liveRealDuration) {
            liveRealDuration.textContent = formatDurationSecs(activeLevelRun.realDuration || 0);
            if (isRealDurationActive) {
                liveRealDuration.className = 'live-info-val text-warning';
            } else {
                liveRealDuration.className = 'live-info-val text-success';
            }
        }
        if (liveReceived) liveReceived.textContent = formatNum(activeLevelRun.totalReceived || 0);
        if (liveSuccess) liveSuccess.textContent = formatNum(activeLevelRun.totalSuccess || 0);
        if (liveDlt) liveDlt.textContent = formatNum(activeLevelRun.totalDlt || 0);
    } else {
        // Show last level run status or just static
        if (levelRuns.length > 0) {
            const lastRun = levelRuns[0];
            liveInfoPanel.style.display = 'flex';
            if (liveStatus) {
                liveStatus.textContent = lastRun.status;
                if (lastRun.status === 'COMPLETADO') {
                    liveStatus.className = 'live-info-val text-success';
                } else {
                    liveStatus.className = 'live-info-val text-muted';
                }
            }
            if (liveLevelName) liveLevelName.textContent = lastRun.versionName;
            if (liveStartTime) {
                const date = parseDate(lastRun.startTime);
                liveStartTime.textContent = date.toTimeString().split(' ')[0];
            }
            if (liveDuration) liveDuration.textContent = formatDurationSecs(lastRun.duration);
            if (liveRealDuration) {
                liveRealDuration.textContent = formatDurationSecs(lastRun.realDuration || 0);
                if (lastRun.status === 'COMPLETADO') {
                    liveRealDuration.className = 'live-info-val text-success';
                } else if (lastRun.status === 'PROCESANDO') {
                    liveRealDuration.className = 'live-info-val text-warning';
                } else {
                    liveRealDuration.className = 'live-info-val text-muted';
                }
            }
            if (liveReceived) liveReceived.textContent = formatNum(lastRun.totalReceived || 0);
            if (liveSuccess) liveSuccess.textContent = formatNum(lastRun.totalSuccess || 0);
            if (liveDlt) liveDlt.textContent = formatNum(lastRun.totalDlt || 0);
        } else {
            liveInfoPanel.style.display = 'flex';
            if (liveStatus) {
                liveStatus.textContent = 'DESCONECTADO';
                liveStatus.className = 'live-info-val text-muted';
            }
            if (liveLevelName) liveLevelName.textContent = '--';
            if (liveStartTime) liveStartTime.textContent = '--:--:--';
            if (liveDuration) liveDuration.textContent = '0s';
            if (liveRealDuration) {
                liveRealDuration.textContent = '0s';
                liveRealDuration.className = 'live-info-val text-muted';
            }
            if (liveReceived) liveReceived.textContent = '0';
            if (liveSuccess) liveSuccess.textContent = '0';
            if (liveDlt) liveDlt.textContent = '0';
        }
    }
}

function renderLevelSummaryTable() {
    const tbody = document.getElementById('tbody-level-summary');
    if (!tbody) return;

    tbody.innerHTML = '';

    if (levelRuns.length === 0) {
        tbody.innerHTML = `
            <tr>
                <td colspan="12">
                    <div class="empty-state">
                        <i data-lucide="bar-chart-2" style="width: 48px; height: 48px;"></i>
                        <p>No hay historial de procesamiento registrado.</p>
                    </div>
                </td>
            </tr>
        `;
        if (window.lucide) lucide.createIcons();
        return;
    }

    // Update sort headers indicators in HTML for level runs
    updateLevelRunsSortHeaders();

    // Sort levelRuns in-place based on levelRunsSortKey and levelRunsSortDir
    levelRuns.sort((a, b) => {
        let valA = a[levelRunsSortKey];
        let valB = b[levelRunsSortKey];

        // Handle string comparison (versionName, startTime, endTime, status, lastUpdated)
        if (typeof valA === 'string' || valA instanceof String) {
            valA = valA.toLowerCase();
            valB = (valB || '').toLowerCase();
            if (valA < valB) return levelRunsSortDir === 'asc' ? -1 : 1;
            if (valA > valB) return levelRunsSortDir === 'asc' ? 1 : -1;
            return 0;
        }

        // Handle numeric comparison (duration, id, totalReceived, totalSuccess, totalDlt)
        valA = valA || 0;
        valB = valB || 0;
        return levelRunsSortDir === 'asc' ? valA - valB : valB - valA;
    });

    levelRuns.forEach(run => {
        const tr = document.createElement('tr');

        const startText = formatDatetime(run.startTime);
        const endText = run.endTime ? formatDatetime(run.endTime) : 'En proceso...';
        const durationText = formatDurationSecs(run.duration);
        const lastUpdatedText = run.lastUpdated ? formatDatetime(run.lastUpdated) : startText;

        const receivedText = formatNum(run.totalReceived || 0);
        const successText = formatNum(run.totalSuccess || 0);
        const dltText = formatNum(run.totalDlt || 0);

        let statusClass = 'badge-status-failed'; // default fallback
        if (run.status === 'COMPLETADO') {
            statusClass = 'badge-status-success';
        } else if (run.status === 'PROCESANDO') {
            statusClass = 'badge-status-inprogress';
        } else if (run.status === 'PAUSADO') {
            statusClass = 'badge-status-paused';
        }

        // ID of row
        tr.id = `level-run-row-${run.id}`;

        const isExpanded = expandedLevelRunIds.has(run.id);
        const chartIcon = isExpanded ? 'chevron-up' : 'pie-chart';
        const chartBtnClass = isExpanded ? 'btn-secondary' : 'btn-primary';

        tr.innerHTML = `
            <td style="font-weight: 600; color: white;">${run.versionName}</td>
            <td>${startText}</td>
            <td>${endText}</td>
            <td id="duration-val-${run.id}">${durationText}</td>
            <td id="real-duration-val-${run.id}" class="text-success" style="font-weight: 600;">${formatDurationSecs(run.realDuration || 0)}</td>
            <td><span style="background: rgba(255,255,255,0.05); padding: 2px 6px; border-radius: 4px; font-size: 0.75rem; border: 1px solid var(--border-color);">${run.topicFilter || 'TODOS'}</span></td>
            <td id="received-val-${run.id}">${receivedText}</td>
            <td id="success-val-${run.id}">${successText}</td>
            <td id="dlt-val-${run.id}">${dltText}</td>
            <td>${lastUpdatedText}</td>
            <td>
                <span class="badge-status ${statusClass}">
                    ${run.status}
                </span>
            </td>
            <td>
                <div class="btn-action-group">
                    <button class="btn ${chartBtnClass} btn-sm btn-icon-only btn-toggle-run-chart" onclick="toggleLevelRunChart(${run.id}, this)" title="Ver resumen visual">
                        <i data-lucide="${chartIcon}" style="width: 14px; height: 14px;"></i>
                    </button>
                    <button class="btn btn-danger btn-sm btn-icon-only btn-delete-run" onclick="deleteLevelRun(${run.id}, '${run.versionName}', this)" title="Eliminar registro">
                        <i data-lucide="trash-2" style="width: 14px; height: 14px;"></i>
                    </button>
                </div>
            </td>
        `;
        tbody.appendChild(tr);

        // If it is in the expanded set, render the details row immediately
        if (isExpanded) {
            renderLevelRunDetailsRow(run.id, tr);
        }
    });

    // Sync state of top toggle all button
    const btnToggleAll = document.getElementById('btn-toggle-all-charts');
    const lblToggleAll = document.getElementById('lbl-toggle-all-charts');
    if (btnToggleAll && lblToggleAll) {
        const allExpanded = levelRuns.length > 0 && levelRuns.every(run => expandedLevelRunIds.has(run.id));
        if (allExpanded) {
            btnToggleAll.innerHTML = `<i data-lucide="minimize-2" style="width: 14px; height: 14px; margin-right: 4px;"></i> <span id="lbl-toggle-all-charts">Contraer Gráficos</span>`;
        } else {
            btnToggleAll.innerHTML = `<i data-lucide="expand" style="width: 14px; height: 14px; margin-right: 4px;"></i> <span id="lbl-toggle-all-charts">Expandir Gráficos</span>`;
        }
    }

    if (window.lucide) lucide.createIcons();
}

window.toggleLevelRunChart = function (runId, button) {
    const masterRow = document.getElementById(`level-run-row-${runId}`);
    let detailsRow = document.getElementById(`level-run-details-row-${runId}`);

    if (detailsRow) {
        detailsRow.remove();
        masterRow.classList.remove('expanded-row-details');
        expandedLevelRunIds.delete(runId);
        if (button) {
            button.className = 'btn btn-primary btn-sm btn-icon-only btn-toggle-run-chart';
            button.innerHTML = '<i data-lucide="pie-chart" style="width: 14px; height: 14px;"></i>';
        }
    } else {
        expandedLevelRunIds.add(runId);
        masterRow.classList.add('expanded-row-details');
        if (button) {
            button.className = 'btn btn-secondary btn-sm btn-icon-only btn-toggle-run-chart';
            button.innerHTML = '<i data-lucide="chevron-up" style="width: 14px; height: 14px;"></i>';
        }
        renderLevelRunDetailsRow(runId, masterRow);
    }

    // Sync top toggle button label & icon
    const btnToggleAll = document.getElementById('btn-toggle-all-charts');
    const lblToggleAll = document.getElementById('lbl-toggle-all-charts');
    if (btnToggleAll && lblToggleAll) {
        const allExpanded = levelRuns.length > 0 && levelRuns.every(run => expandedLevelRunIds.has(run.id));
        if (allExpanded) {
            btnToggleAll.innerHTML = `<i data-lucide="minimize-2" style="width: 14px; height: 14px; margin-right: 4px;"></i> <span id="lbl-toggle-all-charts">Contraer Gráficos</span>`;
        } else {
            btnToggleAll.innerHTML = `<i data-lucide="expand" style="width: 14px; height: 14px; margin-right: 4px;"></i> <span id="lbl-toggle-all-charts">Expandir Gráficos</span>`;
        }
    }
    if (window.lucide) lucide.createIcons();
};

window.renderLevelRunDetailsRow = function (runId, masterRowElement) {
    const run = levelRuns.find(item => item.id === runId);
    if (!run) return;

    let detailsRow = document.getElementById(`level-run-details-row-${runId}`);
    const isNew = !detailsRow;

    if (isNew) {
        detailsRow = document.createElement('tr');
        detailsRow.id = `level-run-details-row-${runId}`;
        detailsRow.className = 'level-run-details-row';
    }

    const mode = levelRunChartModes[runId] || 'bar';

    const startText = formatDatetime(run.startTime);
    const endText = run.endTime ? formatDatetime(run.endTime) : 'En proceso...';
    const durationText = formatDurationSecs(run.duration);
    const lastUpdatedText = run.lastUpdated ? formatDatetime(run.lastUpdated) : startText;

    let statusClass = 'badge-status-failed';
    if (run.status === 'COMPLETADO') {
        statusClass = 'badge-status-success';
    } else if (run.status === 'PROCESANDO') {
        statusClass = 'badge-status-inprogress';
    } else if (run.status === 'PAUSADO') {
        statusClass = 'badge-status-paused';
    }


    const received = run.totalReceived || 0;
    const success = run.totalSuccess || 0;
    const dlt = run.totalDlt || 0;
    const pending = Math.max(0, received - (success + dlt));

    const totalSum = received || 1;
    const successPct = ((success / totalSum) * 100).toFixed(1);
    const dltPct = ((dlt / totalSum) * 100).toFixed(1);
    const pendingPct = ((pending / totalSum) * 100).toFixed(1);

    const receivedText = formatNum(received);
    const successText = formatNum(success);
    const dltText = formatNum(dlt);
    const pendingText = formatNum(pending);

    let visualContent = '';
    if (mode === 'bar') {
        visualContent = `
            <div class="bar-chart-visualizer">
                <div class="chart-bar-row">
                    <div class="chart-bar-info">
                        <span class="chart-bar-label"><i data-lucide="mail" style="width: 14px; height: 14px; margin-right: 6px; color: var(--primary);"></i>Total Recibidos</span>
                        <span class="chart-bar-value">${receivedText}</span>
                    </div>
                    <div class="chart-bar-track">
                        <div class="chart-bar-fill primary" style="width: 100%"></div>
                    </div>
                </div>
                
                <div class="chart-bar-row">
                    <div class="chart-bar-info">
                        <span class="chart-bar-label"><i data-lucide="check-circle" style="width: 14px; height: 14px; margin-right: 6px; color: var(--success);"></i>Exitosos</span>
                        <span class="chart-bar-value">${successText} <small class="text-muted">(${successPct}%)</small></span>
                    </div>
                    <div class="chart-bar-track">
                        <div class="chart-bar-fill success" style="width: ${successPct}%"></div>
                    </div>
                </div>

                <div class="chart-bar-row">
                    <div class="chart-bar-info">
                        <span class="chart-bar-label"><i data-lucide="alert-triangle" style="width: 14px; height: 14px; margin-right: 6px; color: var(--danger);"></i>DLTs (Fallas)</span>
                        <span class="chart-bar-value">${dltText} <small class="text-muted">(${dltPct}%)</small></span>
                    </div>
                    <div class="chart-bar-track">
                        <div class="chart-bar-fill danger" style="width: ${dltPct}%"></div>
                    </div>
                </div>

                <div class="chart-bar-row">
                    <div class="chart-bar-info">
                        <span class="chart-bar-label"><i data-lucide="clock" style="width: 14px; height: 14px; margin-right: 6px; color: var(--warning);"></i>Pendientes</span>
                        <span class="chart-bar-value">${pendingText} <small class="text-muted">(${pendingPct}%)</small></span>
                    </div>
                    <div class="chart-bar-track">
                        <div class="chart-bar-fill warning" style="width: ${pendingPct}%"></div>
                    </div>
                </div>
            </div>
        `;
    } else {
        // SVG Donuts segments
        const r = 40;
        const circ = 2 * Math.PI * r; // ~251.3

        const sStroke = (success / totalSum) * circ;
        const dStroke = (dlt / totalSum) * circ;
        const pStroke = (pending / totalSum) * circ;

        const sOffset = 0;
        const dOffset = -sStroke;
        const pOffset = -(sStroke + dStroke);

        visualContent = `
            <div class="circular-chart-visualizer">
                <div style="position: relative; width: 140px; height: 140px; display: flex; align-items: center; justify-content: center;">
                    <svg width="140" height="140" viewBox="0 0 100 100" class="donut-chart-svg">
                        <circle cx="50" cy="50" r="40" fill="transparent" stroke="rgba(255,255,255,0.05)" stroke-width="8"></circle>
                        ${success > 0 ? `
                        <circle cx="50" cy="50" r="40" fill="transparent" stroke="var(--success)" stroke-width="8"
                                stroke-dasharray="${sStroke} ${circ}" stroke-dashoffset="${sOffset}"
                                transform="rotate(-90 50 50)" stroke-linecap="round"></circle>` : ''}
                        ${dlt > 0 ? `
                        <circle cx="50" cy="50" r="40" fill="transparent" stroke="var(--danger)" stroke-width="8"
                                stroke-dasharray="${dStroke} ${circ}" stroke-dashoffset="${dOffset}"
                                transform="rotate(-90 50 50)" stroke-linecap="round"></circle>` : ''}
                        ${pending > 0 ? `
                        <circle cx="50" cy="50" r="40" fill="transparent" stroke="var(--warning)" stroke-width="8"
                                stroke-dasharray="${pStroke} ${circ}" stroke-dashoffset="${pOffset}"
                                transform="rotate(-90 50 50)" stroke-linecap="round"></circle>` : ''}
                    </svg>
                    <div style="position: absolute; display: flex; flex-direction: column; align-items: center; justify-content: center; text-align: center;">
                        <span style="font-size: 1.1rem; font-weight: 800; color: white;">${receivedText}</span>
                        <span style="font-size: 0.55rem; font-weight: 700; color: var(--text-muted); letter-spacing: 0.5px; text-transform: uppercase;">Recibidos</span>
                    </div>
                </div>
                <div class="donut-legend">
                    <div class="donut-legend-item">
                        <span class="legend-dot success"></span>
                        <span class="legend-label">Exitosos</span>
                        <span class="legend-val">${successText} <small class="text-muted">(${successPct}%)</small></span>
                    </div>
                    <div class="donut-legend-item">
                        <span class="legend-dot danger"></span>
                        <span class="legend-label">DLTs</span>
                        <span class="legend-val">${dltText} <small class="text-muted">(${dltPct}%)</small></span>
                    </div>
                    <div class="donut-legend-item">
                        <span class="legend-dot warning"></span>
                        <span class="legend-label">Pendientes</span>
                        <span class="legend-val">${pendingText} <small class="text-muted">(${pendingPct}%)</small></span>
                    </div>
                </div>
            </div>
        `;
    }

    detailsRow.innerHTML = `
        <td colspan="12" style="padding: 0;">
            <div class="level-run-chart-container" id="level-run-chart-${runId}">
                <div class="level-run-chart-header">
                    <div class="level-run-chart-title">
                        <i data-lucide="info" style="width: 14px; height: 14px; margin-right: 6px; color: var(--primary);"></i>
                        <span>Resumen Detallado - Corrida #${runId}</span>
                    </div>
                    <div style="display: flex; gap: 8px; align-items: center;">
                        <button class="btn-outline-success" onclick="exportSingleLevelRun(${runId})" title="Exportar resumen de esta corrida a CSV">
                            <i data-lucide="download" style="width: 12px; height: 12px;"></i>
                            <span>Exportar</span>
                        </button>
                        <div class="level-run-chart-toggle-group">
                            <button class="btn-chart-toggle ${mode === 'bar' ? 'active' : ''}" onclick="changeLevelRunChartMode(${runId}, 'bar')" title="Vista de Barras">
                                <i data-lucide="bar-chart-3" style="width: 12px; height: 12px;"></i>
                                <span>Barras</span>
                            </button>
                            <button class="btn-chart-toggle ${mode === 'circle' ? 'active' : ''}" onclick="changeLevelRunChartMode(${runId}, 'circle')" title="Vista Circular">
                                <i data-lucide="pie-chart" style="width: 12px; height: 12px;"></i>
                                <span>Circular</span>
                            </button>
                        </div>
                    </div>
                </div>

                <div class="level-run-chart-body">
                    <div class="level-run-metadata-grid">
                        <div class="meta-card">
                            <span class="meta-label">Nivel</span>
                            <span class="meta-value text-highlight">${run.versionName}</span>
                        </div>
                        <div class="meta-card">
                            <span class="meta-label">ID de Registro</span>
                            <span class="meta-value">#${run.id}</span>
                        </div>
                        <div class="meta-card">
                            <span class="meta-label">Estado de Corrida</span>
                            <span class="meta-value">
                                <span class="badge-status ${statusClass}">${run.status}</span>
                            </span>
                        </div>
                        <div class="meta-card">
                            <span class="meta-label">Duración</span>
                            <span class="meta-value">${durationText}</span>
                        </div>
                        <div class="meta-card">
                            <span class="meta-label">Duración Real</span>
                            <span class="meta-value text-success">${formatDurationSecs(run.realDuration || 0)}</span>
                        </div>
                        <div class="meta-card">
                            <span class="meta-label">Inicio</span>
                            <span class="meta-value">${startText}</span>
                        </div>
                        <div class="meta-card">
                            <span class="meta-label">Término</span>
                            <span class="meta-value">${endText}</span>
                        </div>
                        <div class="meta-card">
                            <span class="meta-label">Término Real</span>
                            <span class="meta-value text-success">${run.realEndTime ? formatDatetime(run.realEndTime) : 'N/A'}</span>
                        </div>
                        <div class="meta-card" style="grid-column: span 1;">
                            <span class="meta-label">Filtro de Medición</span>
                            <span class="meta-value">${run.topicFilter || 'TODOS'}</span>
                        </div>
                        <div class="meta-card" style="grid-column: span 2;">
                            <span class="meta-label">Última Actualización</span>
                            <span class="meta-value">${lastUpdatedText}</span>
                        </div>
                    </div>

                    <div class="level-run-visualization-pane">
                        ${visualContent}
                    </div>
                </div>
            </div>
        </td>
    `;

    if (isNew) {
        masterRowElement.parentNode.insertBefore(detailsRow, masterRowElement.nextSibling);
    }

    if (window.lucide) lucide.createIcons();
};

window.changeLevelRunChartMode = function (runId, mode) {
    levelRunChartModes[runId] = mode;
    const masterRow = document.getElementById(`level-run-row-${runId}`);
    if (masterRow) {
        renderLevelRunDetailsRow(runId, masterRow);
    }
};

window.toggleAllLevelRunCharts = function () {
    if (levelRuns.length === 0) return;

    const allExpanded = levelRuns.every(run => expandedLevelRunIds.has(run.id));

    levelRuns.forEach(run => {
        const masterRow = document.getElementById(`level-run-row-${run.id}`);
        if (!masterRow) return;

        const btnToggle = masterRow.querySelector('.btn-toggle-run-chart');

        if (allExpanded) {
            // Collapse all
            const detailsRow = document.getElementById(`level-run-details-row-${run.id}`);
            if (detailsRow) detailsRow.remove();
            masterRow.classList.remove('expanded-row-details');
            expandedLevelRunIds.delete(run.id);
            if (btnToggle) {
                btnToggle.className = 'btn btn-primary btn-sm btn-icon-only btn-toggle-run-chart';
                btnToggle.innerHTML = '<i data-lucide="pie-chart" style="width: 14px; height: 14px;"></i>';
            }
        } else {
            // Expand all
            if (!expandedLevelRunIds.has(run.id)) {
                expandedLevelRunIds.add(run.id);
                masterRow.classList.add('expanded-row-details');
                if (btnToggle) {
                    btnToggle.className = 'btn btn-secondary btn-sm btn-icon-only btn-toggle-run-chart';
                    btnToggle.innerHTML = '<i data-lucide="chevron-up" style="width: 14px; height: 14px;"></i>';
                }
                renderLevelRunDetailsRow(run.id, masterRow);
            }
        }
    });

    // Sync top toggle button label & icon
    const btnToggleAll = document.getElementById('btn-toggle-all-charts');
    const lblToggleAll = document.getElementById('lbl-toggle-all-charts');
    if (btnToggleAll && lblToggleAll) {
        if (!allExpanded) {
            btnToggleAll.innerHTML = `<i data-lucide="minimize-2" style="width: 14px; height: 14px; margin-right: 4px;"></i> <span id="lbl-toggle-all-charts">Contraer Gráficos</span>`;
        } else {
            btnToggleAll.innerHTML = `<i data-lucide="expand" style="width: 14px; height: 14px; margin-right: 4px;"></i> <span id="lbl-toggle-all-charts">Expandir Gráficos</span>`;
        }
    }

    if (window.lucide) lucide.createIcons();
};

window.deleteLevelRun = async function (runId, runName, btn) {
    const confirmed = await showConfirmModal(
        'Eliminar Registro',
        `¿Estás seguro de que deseas eliminar el registro del nivel "${runName}"? Esta acción es irreversible.`,
        'danger'
    );

    if (confirmed) {
        toggleButtonLoading(btn, true);
        try {
            const response = await fetch(`${API_BASE}/level-runs/${runId}`, {
                method: 'DELETE'
            });
            const result = await response.json();

            if (response.ok && result.success) {
                showToast('Registro Eliminado', `Se ha eliminado el registro de "${runName}".`, 'success');
                logAction(`Registro de nivel "${runName}" eliminado.`);

                // Remove from local list
                levelRuns = levelRuns.filter(r => r.id !== runId);
                localStorage.setItem('levelRuns', JSON.stringify(levelRuns));
                localStorage.removeItem(`run_duration_${runId}`);
                localStorage.removeItem(`run_real_duration_${runId}`);
                localStorage.removeItem(`run_real_end_time_${runId}`);
                localStorage.removeItem(`run_received_${runId}`);
                localStorage.removeItem(`run_success_${runId}`);
                localStorage.removeItem(`run_dlt_${runId}`);

                // If the deleted run was the active run
                if (activeLevelRun && activeLevelRun.id === runId) {
                    if (activeLevelIntervalId) {
                        clearInterval(activeLevelIntervalId);
                        activeLevelIntervalId = null;
                    }
                    activeLevelRun = null;
                    updateLiveInfoPanel();
                }

                // Show/hide sidebar tab
                const sidebarTab = document.getElementById('menu-item-level-summary-container');
                if (sidebarTab) {
                    sidebarTab.style.display = levelRuns.length > 0 ? 'block' : 'none';
                }

                // If no more level runs and currently on the summary tab, navigate back to dashboard
                if (levelRuns.length === 0) {
                    const activeTab = document.querySelector('.menu-item.active');
                    if (activeTab && activeTab.getAttribute('data-target') === 'view-level-summary') {
                        const dashboardMenuItem = document.querySelector('.menu-item[data-target="view-dashboard"]');
                        if (dashboardMenuItem) dashboardMenuItem.click();
                    }
                }

                renderLevelSummaryTable();
            } else {
                showToast('Error', result.message || 'No se pudo eliminar el registro.', 'error');
            }
        } catch (err) {
            console.error("Error deleting level run:", err);
            showToast('Error', 'No se pudo conectar con el servidor para eliminar el registro.', 'error');
        } finally {
            toggleButtonLoading(btn, false);
        }
    }
};

function handleManualReconnection() {
    const selectLevelFlow = document.getElementById('select-level-flow');
    const selectedLevel = selectLevelFlow ? selectLevelFlow.value : '';

    if (!selectedLevel) {
        showToast('Nivel Requerido', 'Por favor, seleccione un nivel o flujo de procesamiento antes de conectar.', 'warning');
        if (selectLevelFlow) {
            selectLevelFlow.focus();
            selectLevelFlow.style.borderColor = 'var(--warning)';
            setTimeout(() => {
                selectLevelFlow.style.borderColor = '';
            }, 3000);
        }
        return;
    }

    if (!activeLevelRun) {
        // If there is no active run but a level is selected, initiate/reopen the run
        triggerLevelSelectionConfirmation(selectedLevel);
    } else {
        // If there is already an active run in progress, just reconnect SSE
        logAction("Conectando en tiempo real con el servidor para el nivel seleccionado...");
        connectSSE();
        loadAllData();
    }
}

async function loadLevelRuns() {
    try {
        const response = await fetch(`${API_BASE}/level-runs`);
        if (!response.ok) throw new Error('Level runs API error');
        const json = await response.json();
        levelRuns = json.data || [];

        // Reconcile durations and metrics from localStorage
        levelRuns.forEach(run => {
            const localDur = localStorage.getItem(`run_duration_${run.id}`);
            if (localDur) {
                const parsedDur = parseInt(localDur);
                if (!isNaN(parsedDur) && parsedDur > (run.duration || 0)) {
                    run.duration = parsedDur;
                    if (run.status === 'PROCESANDO') {
                        saveLevelRunToDb(run);
                    }
                }
            }
            const localRec = localStorage.getItem(`run_received_${run.id}`);
            const localSucc = localStorage.getItem(`run_success_${run.id}`);
            const localDlt = localStorage.getItem(`run_dlt_${run.id}`);
            if (localRec) run.totalReceived = parseInt(localRec) || run.totalReceived || 0;
            if (localSucc) run.totalSuccess = parseInt(localSucc) || run.totalSuccess || 0;
            if (localDlt) run.totalDlt = parseInt(localDlt) || run.totalDlt || 0;
            const localRealDur = localStorage.getItem(`run_real_duration_${run.id}`);
            if (localRealDur) run.realDuration = parseInt(localRealDur) || run.realDuration || 0;
            const localRealEndTime = localStorage.getItem(`run_real_end_time_${run.id}`);
            if (localRealEndTime) run.realEndTime = localRealEndTime || run.realEndTime;
        });

        // Show/hide sidebar tab based on level runs history
        const sidebarTab = document.getElementById('menu-item-level-summary-container');
        if (sidebarTab) {
            sidebarTab.style.display = levelRuns.length > 0 ? 'block' : 'none';
        }

        // Sync local storage state to match DB
        localStorage.setItem('levelRuns', JSON.stringify(levelRuns));

        // Find if there is an active run
        activeLevelRun = levelRuns.find(run => run.status === 'PROCESANDO');
        if (activeLevelRun) {
            // Restore select
            const selectLevelFlow = document.getElementById('select-level-flow');
            if (selectLevelFlow) {
                selectLevelFlow.value = activeLevelRun.level;
            }
            startActiveLevelTimer();
            // Automatically connect SSE on load/refresh if there is an active processing run
            connectSSE();
        }

        updateLiveInfoPanel();
        renderLevelSummaryTable();
    } catch (error) {
        console.error('Failed to load level runs from database, falling back to LocalStorage:', error);
        levelRuns = JSON.parse(localStorage.getItem('levelRuns') || '[]');

        // Reconcile durations and metrics from localStorage in fallback
        levelRuns.forEach(run => {
            const localDur = localStorage.getItem(`run_duration_${run.id}`);
            if (localDur) {
                const parsedDur = parseInt(localDur);
                if (!isNaN(parsedDur) && parsedDur > (run.duration || 0)) {
                    run.duration = parsedDur;
                }
            }
            const localRec = localStorage.getItem(`run_received_${run.id}`);
            const localSucc = localStorage.getItem(`run_success_${run.id}`);
            const localDlt = localStorage.getItem(`run_dlt_${run.id}`);
            if (localRec) run.totalReceived = parseInt(localRec) || run.totalReceived || 0;
            if (localSucc) run.totalSuccess = parseInt(localSucc) || run.totalSuccess || 0;
            if (localDlt) run.totalDlt = parseInt(localDlt) || run.totalDlt || 0;
            const localRealDur = localStorage.getItem(`run_real_duration_${run.id}`);
            if (localRealDur) run.realDuration = parseInt(localRealDur) || run.realDuration || 0;
            const localRealEndTime = localStorage.getItem(`run_real_end_time_${run.id}`);
            if (localRealEndTime) run.realEndTime = localRealEndTime || run.realEndTime;
        });

        const sidebarTab = document.getElementById('menu-item-level-summary-container');
        if (sidebarTab) {
            sidebarTab.style.display = levelRuns.length > 0 ? 'block' : 'none';
        }

        activeLevelRun = levelRuns.find(run => run.status === 'PROCESANDO');
        if (activeLevelRun) {
            const selectLevelFlow = document.getElementById('select-level-flow');
            if (selectLevelFlow) {
                selectLevelFlow.value = activeLevelRun.level;
            }
            startActiveLevelTimer();
            // Automatically connect SSE on load/refresh if there is an active processing run
            connectSSE();
        }
        updateLiveInfoPanel();
        renderLevelSummaryTable();
    }
}

async function saveLevelRunToDb(run) {
    if (!run) return;
    try {
        const response = await fetch(`${API_BASE}/level-runs`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(run)
        });
        if (!response.ok) throw new Error('Save level run API error');
    } catch (error) {
        console.error('Failed to save level run to database:', error);
    }
}

function updateLevelRunsSortHeaders() {
    const headers = document.querySelectorAll('#view-level-summary th.sortable');
    headers.forEach(th => {
        const key = th.getAttribute('data-sort-key');
        const icon = th.querySelector('.sort-icon');
        if (!icon) return;

        if (key === levelRunsSortKey) {
            icon.textContent = levelRunsSortDir === 'asc' ? ' ▲' : ' ▼';
            th.style.color = 'var(--primary)';
        } else {
            icon.textContent = ' ⇅';
            th.style.color = '';
        }
    });
}

async function loadLevels(selectedVal = null) {
    try {
        const response = await fetch(`${API_BASE}/levels`);
        if (!response.ok) throw new Error('Levels API error');
        const json = await response.json();
        const levels = json.data || [];
        const selectLevelFlow = document.getElementById('select-level-flow');
        if (selectLevelFlow) {
            // Keep only the first default option
            selectLevelFlow.innerHTML = '<option value="" disabled selected>Seleccione un nivel...</option>';
            levels.forEach(lvl => {
                const opt = document.createElement('option');
                opt.value = lvl.name;
                opt.textContent = lvl.name;
                opt.setAttribute('data-id', lvl.id);
                selectLevelFlow.appendChild(opt);
            });
            if (selectedVal) {
                selectLevelFlow.value = selectedVal;
            } else if (activeLevelRun) {
                selectLevelFlow.value = activeLevelRun.level;
            }
        }
    } catch (error) {
        console.error('Failed to load levels from database:', error);
        showToast('Error de Carga', 'No se pudieron recuperar los niveles de la base de datos.', 'error');
    }
}

function incrementLocalMetric(type, microservice) {
    if (!globalMetricsData) return;

    // Ensure microservices list exists
    if (!globalMetricsData.microservices) {
        globalMetricsData.microservices = [];
    }

    // Find or create microservice entry in local state
    let ms = globalMetricsData.microservices.find(m => m.ms === microservice);
    if (!ms) {
        ms = {
            ms: microservice,
            msgReceived: 0,
            msgSuccess: 0,
            msgPending: 0,
            msgDLQRemaining: 0,
            successRate: 0.0
        };
        globalMetricsData.microservices.push(ms);
    }

    if (type === 'received') {
        globalMetricsData.totalMsgReceived = (globalMetricsData.totalMsgReceived || 0) + 1;
        globalMetricsData.totalMsgPendingProcessing = (globalMetricsData.totalMsgPendingProcessing || 0) + 1;
        ms.msgReceived++;
        ms.msgPending++;
    } else if (type === 'success') {
        globalMetricsData.totalMsgSuccessfully = (globalMetricsData.totalMsgSuccessfully || 0) + 1;
        globalMetricsData.totalMsgPendingProcessing = Math.max(0, (globalMetricsData.totalMsgPendingProcessing || 0) - 1);
        ms.msgSuccess++;
        ms.msgPending = Math.max(0, ms.msgPending - 1);
    } else if (type === 'dlt') {
        globalMetricsData.totalMsgDLQRemaining = (globalMetricsData.totalMsgDLQRemaining || 0) + 1;
        globalMetricsData.totalMsgDLQ = (globalMetricsData.totalMsgDLQ || 0) + 1;
        globalMetricsData.totalMsgPendingProcessing = Math.max(0, (globalMetricsData.totalMsgPendingProcessing || 0) - 1);
        ms.msgDLQRemaining++;
        ms.msgPending = Math.max(0, ms.msgPending - 1);
    }

    // Recalculate success rates
    if (ms.msgReceived > 0) {
        ms.successRate = (ms.msgSuccess * 100.0) / ms.msgReceived;
    } else {
        ms.successRate = 0.0;
    }

    const totalRec = globalMetricsData.totalMsgReceived || 1;
    globalMetricsData.overallSuccessRate = ((globalMetricsData.totalMsgSuccessfully || 0) * 100.0) / totalRec;

    // Instantly update basic counters on screen
    updateRealtimeCounters();
    updateActiveLevelRunMetrics();
}

function updateRealtimeCounters() {
    if (!globalMetricsData) return;

    // Fast text updates to avoid rebuilding the DOM
    const totalRecEl = document.getElementById('val-total-received');
    if (totalRecEl) totalRecEl.textContent = formatNum(globalMetricsData.totalMsgReceived);

    const totalSuccEl = document.getElementById('val-total-success');
    if (totalSuccEl) totalSuccEl.textContent = formatNum(globalMetricsData.totalMsgSuccessfully);

    const totalPendEl = document.getElementById('val-total-pending');
    if (totalPendEl) totalPendEl.textContent = formatNum(Math.max(0, globalMetricsData.totalMsgPendingProcessing || 0));

    const totalDltEl = document.getElementById('val-total-dlt');
    if (totalDltEl) totalDltEl.textContent = formatNum(globalMetricsData.totalMsgDLQRemaining);

    const dltReprocessedEl = document.getElementById('val-dlt-reprocessed');
    if (dltReprocessedEl) {
        const dltReprocessed = globalMetricsData.totalMsgReprocessedSuccessfully || 0;
        dltReprocessedEl.textContent = `${formatNum(dltReprocessed)} rep.`;
    }

    const successRate = globalMetricsData.overallSuccessRate || 0;
    const badgeEl = document.getElementById('lbl-success-percent-badge');
    if (badgeEl) badgeEl.textContent = `${successRate.toFixed(1)}%`;

    const subtextEl = document.getElementById('lbl-success-percent');
    if (subtextEl) subtextEl.textContent = `${successRate.toFixed(2)}% del tráfico total procesado con éxito.`;

    const pbSuccess = document.getElementById('pb-success-rate');
    if (pbSuccess) pbSuccess.style.width = `${successRate}%`;

    const totalRec = globalMetricsData.totalMsgReceived || 1;
    const pendingVal = globalMetricsData.totalMsgPendingProcessing || 0;
    const pendingPercent = Math.min((pendingVal * 100) / totalRec, 100);
    const pbPending = document.getElementById('pb-pending-rate');
    if (pbPending) pbPending.style.width = `${pendingPercent}%`;

    const dltRemaining = globalMetricsData.totalMsgDLQRemaining || 0;
    const dltTotal = globalMetricsData.totalMsgDLQ || 0;
    const dltPercent = dltTotal > 0 ? Math.min((dltRemaining * 100) / dltTotal, 100) : 0;
    const pbDlt = document.getElementById('pb-dlt-rate');
    if (pbDlt) pbDlt.style.width = `${dltPercent}%`;

    const dltSubtext = document.getElementById('lbl-dlt-subtext');
    if (dltSubtext) {
        if (dltRemaining > 0) {
            dltSubtext.textContent = `${dltRemaining} errores DLT restantes.`;
            dltSubtext.style.color = 'var(--danger)';
        } else {
            dltSubtext.textContent = 'Cero errores DLT pendientes.';
            dltSubtext.style.color = 'var(--success)';
        }
    }
}

function updateActiveLevelRunMetrics() {
    if (activeLevelRun && activeLevelRun.status === 'PROCESANDO' && globalMetricsData) {
        activeLevelRun.totalReceived = globalMetricsData.totalMsgReceived || 0;
        activeLevelRun.totalSuccess = globalMetricsData.totalMsgSuccessfully || 0;
        activeLevelRun.totalDlt = globalMetricsData.totalMsgDLQRemaining || 0;
        activeLevelRun.lastUpdated = new Date().toISOString();

        const offset = (globalMetricsData && globalMetricsData.timestamp) ? (globalMetricsData.timestamp - Date.now()) : 0;
        const adjustedStartTime = parseDate(activeLevelRun.startTime).getTime() + offset;
        if (globalMetricsData.lastMessageTimestamp && globalMetricsData.lastMessageTimestamp >= adjustedStartTime) {
            activeLevelRun.realEndTime = new Date(globalMetricsData.lastMessageTimestamp).toISOString();
            activeLevelRun.realDuration = Math.round((globalMetricsData.lastMessageTimestamp - adjustedStartTime) / 1000);
        } else {
            activeLevelRun.realDuration = 0;
            activeLevelRun.realEndTime = null;
        }

        // Save to local storage
        localStorage.setItem('levelRuns', JSON.stringify(levelRuns));
        localStorage.setItem(`run_received_${activeLevelRun.id}`, activeLevelRun.totalReceived);
        localStorage.setItem(`run_success_${activeLevelRun.id}`, activeLevelRun.totalSuccess);
        localStorage.setItem(`run_dlt_${activeLevelRun.id}`, activeLevelRun.totalDlt);
        localStorage.setItem(`run_real_duration_${activeLevelRun.id}`, activeLevelRun.realDuration);
        if (activeLevelRun.realEndTime) {
            localStorage.setItem(`run_real_end_time_${activeLevelRun.id}`, activeLevelRun.realEndTime);
        } else {
            localStorage.removeItem(`run_real_end_time_${activeLevelRun.id}`);
        }

        // Update UI
        updateLiveInfoPanel();

        // Also update table cells directly if table row exists in level summary view
        const receivedCell = document.getElementById(`received-val-${activeLevelRun.id}`);
        if (receivedCell) receivedCell.textContent = formatNum(activeLevelRun.totalReceived);
        const successCell = document.getElementById(`success-val-${activeLevelRun.id}`);
        if (successCell) successCell.textContent = formatNum(activeLevelRun.totalSuccess);
        const dltCell = document.getElementById(`dlt-val-${activeLevelRun.id}`);
        if (dltCell) dltCell.textContent = formatNum(activeLevelRun.totalDlt);
        const realDurationCell = document.getElementById(`real-duration-val-${activeLevelRun.id}`);
        if (realDurationCell) realDurationCell.textContent = formatDurationSecs(activeLevelRun.realDuration || 0);

        // Update details chart row in real-time if it is expanded
        if (expandedLevelRunIds.has(activeLevelRun.id)) {
            const masterRow = document.getElementById(`level-run-row-${activeLevelRun.id}`);
            if (masterRow) {
                renderLevelRunDetailsRow(activeLevelRun.id, masterRow);
            }
        }
    }
}

function clearLevelRunsLocalStorage() {
    localStorage.removeItem('levelRuns');
    const keysToRemove = [];
    for (let i = 0; i < localStorage.length; i++) {
        const key = localStorage.key(i);
        if (key && (key.startsWith('run_duration_') ||
            key.startsWith('run_real_duration_') ||
            key.startsWith('run_real_end_time_') ||
            key.startsWith('run_received_') ||
            key.startsWith('run_success_') ||
            key.startsWith('run_dlt_'))) {
            keysToRemove.push(key);
        }
    }
    keysToRemove.forEach(key => localStorage.removeItem(key));
}

// Helpers for DLT errors filtering and export
window.exportFilteredDltErrors = async function () {
    const searchQuery = document.getElementById('input-search-dlt')?.value.trim() || '';
    const msFilter = document.getElementById('select-filter-dlt-ms')?.value || '';
    const topicFilter = document.getElementById('select-filter-dlt-topic')?.value || '';
    const statusFilter = document.getElementById('select-filter-dlt-status')?.value || '';
    const typeFilter = document.getElementById('select-filter-dlt-type')?.value || '';

    try {
        const params = new URLSearchParams({
            page: 0,
            size: 1000000,
            microservice: msFilter,
            microserviceMode: dltFilterMsMode,
            topic: topicFilter,
            topicMode: dltFilterTopicMode,
            status: statusFilter,
            statusMode: dltFilterStatusMode,
            errorType: typeFilter,
            errorTypeMode: dltFilterTypeMode,
            search: searchQuery
        });

        const response = await fetch(`${API_BASE}/dlt/list?${params.toString()}`);
        if (!response.ok) throw new Error('DLT list API error for export');
        const json = await response.json();
        const list = json.data?.items || [];

        if (list.length === 0) {
            showToast('Sin datos', 'No hay errores que exportar en la lista actual.', 'warning');
            return;
        }

        let csvContent = '\uFEFF'; // UTF-8 BOM
        csvContent += 'ID,Microservicio,Topic,ControlSenseID,ErrorType,ErrorMessage,ReprocessCount,ReprocessedSuccessfully,LastReprocessResult,OriginalValue\n';

        list.forEach(item => {
            const row = [
                item.dltId,
                `"${(item.microservice || '').replace(/"/g, '""')}"`,
                `"${(item.topic || '').replace(/"/g, '""')}"`,
                `"${(item.controlSenseId || '').replace(/"/g, '""')}"`,
                `"${(item.errorType || '').replace(/"/g, '""')}"`,
                `"${(item.errorMessage || '').replace(/[\n\r]/g, ' ').replace(/"/g, '""')}"`,
                item.reprocessCount,
                item.reprocessedSuccessfully,
                `"${(item.lastReprocessResult || '').replace(/"/g, '""')}"`,
                `"${(item.originalValue || '').replace(/[\n\r]/g, ' ').replace(/"/g, '""')}"`
            ];
            csvContent += row.join(',') + '\n';
        });

        downloadFile(csvContent, 'dlt_errors_filtered_export.csv', 'text/csv;charset=utf-8;');
        showToast('Exportación Exitosa', `Se exportaron ${list.length} errores DLT a CSV.`, 'success');
        logAction(`Exportados ${list.length} errores DLT filtrados a archivo CSV.`);
    } catch (error) {
        console.error('Failed to export filtered DLT errors:', error);
        showToast('Error de Exportación', 'No se pudieron recuperar los errores filtrados para la exportación.', 'error');
    }
};

// Helpers for Level Summary runs export
window.exportSingleLevelRun = function (runId) {
    const run = levelRuns.find(r => r.id === runId);
    if (!run) return;

    let csvContent = '\uFEFF'; // UTF-8 BOM
    csvContent += 'ID Corrida,Nivel / Flujo,Estado,Inicio,Término,Última Actualización,Duración Total (s),Mensajes Recibidos,Mensajes Exitosos,Mensajes DLTs,Porcentaje Éxito (%),Porcentaje DLT (%)\n';

    const startText = formatDatetime(run.startTime);
    const endText = run.endTime ? formatDatetime(run.endTime) : 'En proceso...';
    const lastUpdatedText = run.lastUpdated ? formatDatetime(run.lastUpdated) : startText;

    const received = run.totalReceived || 0;
    const success = run.totalSuccess || 0;
    const dlt = run.totalDlt || 0;
    const totalSum = received || 1;
    const successPct = ((success / totalSum) * 100).toFixed(1);
    const dltPct = ((dlt / totalSum) * 100).toFixed(1);

    const row = [
        run.id,
        `"${run.versionName.replace(/"/g, '""')}"`,
        `"${run.status.replace(/"/g, '""')}"`,
        `"${startText}"`,
        `"${endText}"`,
        `"${lastUpdatedText}"`,
        run.duration || 0,
        received,
        success,
        dlt,
        successPct,
        dltPct
    ];
    csvContent += row.join(',') + '\n';

    const sanitizedName = run.versionName.replace(/[^a-zA-Z0-9]/g, '_');
    downloadFile(csvContent, `resumen_nivel_${sanitizedName}_run_${run.id}.csv`, 'text/csv;charset=utf-8;');
    showToast('Exportación Exitosa', `Se exportó el resumen de "${run.versionName}".`, 'success');
};

window.exportAllLevelRuns = function () {
    if (levelRuns.length === 0) {
        showToast('Sin datos', 'No hay registros de niveles que exportar.', 'warning');
        return;
    }

    let csvContent = '\uFEFF'; // UTF-8 BOM
    csvContent += 'ID Corrida,Nivel / Flujo,Estado,Inicio,Término,Última Actualización,Duración Total (s),Mensajes Recibidos,Mensajes Exitosos,Mensajes DLTs,Porcentaje Éxito (%),Porcentaje DLT (%)\n';

    levelRuns.forEach(run => {
        const startText = formatDatetime(run.startTime);
        const endText = run.endTime ? formatDatetime(run.endTime) : 'En proceso...';
        const lastUpdatedText = run.lastUpdated ? formatDatetime(run.lastUpdated) : startText;

        const received = run.totalReceived || 0;
        const success = run.totalSuccess || 0;
        const dlt = run.totalDlt || 0;
        const totalSum = received || 1;
        const successPct = ((success / totalSum) * 100).toFixed(1);
        const dltPct = ((dlt / totalSum) * 100).toFixed(1);

        const row = [
            run.id,
            `"${run.versionName.replace(/"/g, '""')}"`,
            `"${run.status.replace(/"/g, '""')}"`,
            `"${startText}"`,
            `"${endText}"`,
            `"${lastUpdatedText}"`,
            run.duration || 0,
            received,
            success,
            dlt,
            successPct,
            dltPct
        ];
        csvContent += row.join(',') + '\n';
    });

    downloadFile(csvContent, 'resumen_procesamiento_niveles_todos.csv', 'text/csv;charset=utf-8;');
    showToast('Exportación Exitosa', `Se han exportado ${levelRuns.length} registros de niveles.`, 'success');
};

