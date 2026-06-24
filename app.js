/* ==========================================
   INTERACTIVE KAFKA SIMULATOR CORE ENGINE
   ========================================== */

// --- 1. CORE DATA STRUCTURES ---

class Message {
    constructor(key, value, partition, offset) {
        this.key = key;
        this.value = value;
        this.partition = partition;
        this.offset = offset;
        this.timestamp = new Date().toLocaleTimeString();
    }
}

class Partition {
    constructor(id) {
        this.id = id;
        this.messages = [];
        this.nextOffset = 0;
        this.assignedConsumerId = null; // ID of the consumer reading from this partition
    }

    append(key, value) {
        const msg = new Message(key, value, this.id, this.nextOffset);
        this.messages.push(msg);
        this.nextOffset++;
        return msg;
    }
}

class Topic {
    constructor(name, numPartitions) {
        this.name = name;
        this.partitions = [];
        for (let i = 0; i < numPartitions; i++) {
            this.partitions.push(new Partition(i));
        }
    }
}

class Consumer {
    constructor(id, name, group) {
        this.id = id;
        this.name = name;
        this.group = group;
        this.active = true;
        this.assignedPartitions = []; // List of {topicName, partitionId}
        this.readOffsets = {}; // Map of "topicName-partitionId" -> currentReadOffset
    }
}

class ConsumerGroup {
    constructor(name) {
        this.name = name;
        this.consumers = [];
    }
}

// --- 2. GLOBAL SIMULATION STATE ---

const state = {
    topics: {},
    consumerGroups: {
        'group-alpha': new ConsumerGroup('group-alpha'),
        'group-beta': new ConsumerGroup('group-beta')
    },
    activeTopic: 'orders-topic',
    stats: {
        produced: 0,
        consumed: 0
    },
    autoProduceTimer: null,
    consumerMessageQueues: {}, // partitionId -> array of messages yet to be consumed
    consumerPollTimers: {},
    consumerCounter: 0,
    currentLevel: 1 // 1: Basic, 2: Intermediate, 3: Advanced
};

// --- 3. EDUCATIONAL GUIDE DICTIONARY ---

const hudDictionary = {
    topic: `<strong>Topic:</strong> A Topic is a logical channel or category to which messages are sent. Think of it like a folder or database table. In our simulator, you can dynamically create topics with 1 to 4 <strong>Partitions</strong>. Every topic has its own set of partition logs.`,
    partition: `<strong>Partition:</strong> Kafka topics are divided into multiple logs called Partitions. This allows Kafka to scale out across multiple servers. Messages within a partition are strictly ordered by offset. A message is written to a single partition based on its <strong>Message Key</strong> (hashing) or round-robin if no key is provided.`,
    offset: `<strong>Offset:</strong> An Offset is a unique, sequential integer assigned to each message in a partition. Offsets are immutable; once written, the order cannot change. Consumers track their progress by periodically committing their read offset pointer (e.g. Offset 4), allowing them to resume exactly where they left off if they restart.`,
    producer: `<strong>Producer:</strong> The Producer sends messages to one or more Kafka topics. When a key is provided, the Producer hashes it (e.g., <code>hash(key) % numPartitions</code>) to send all messages with the same key to the <em>same</em> partition. This guarantees key-based message ordering!`,
    consumer: `<strong>Consumer Group:</strong> A Consumer Group is a set of consumers that cooperate to consume messages from subscribed topics. Kafka guarantees that each partition in a topic is assigned to exactly one consumer in the group, avoiding duplicate processing and allowing highly parallel reading.`,
    rebalance: `<strong>Rebalance:</strong> When a consumer joins or leaves a group (or gets paused/resumed), Kafka triggers a <strong>Rebalance</strong>. Partitions are dynamically reassigned among the active consumers so work is distributed evenly. Notice how the green active assignments update in real-time when you toggle consumers!`
};

// --- 4. CORE ENGINE FUNCTIONS ---

// Hash function to map Message Key -> Partition ID
function getPartitionForKey(key, numPartitions) {
    if (!key) {
        // Round-robin fallback simulated
        return Math.floor(Math.random() * numPartitions);
    }
    // Simple string hashing (djb2)
    let hash = 5381;
    for (let i = 0; i < key.length; i++) {
        hash = ((hash << 5) + hash) + key.charCodeAt(i);
    }
    return Math.abs(hash) % numPartitions;
}

// Kafka partition rebalancing simulation
function triggerRebalance() {
    logHUDEvent('rebalance', 'Broker trigger: Rebalancing consumer group partition assignments.');

    // Reset partition assignments on the broker topics
    for (let topicName in state.topics) {
        const topic = state.topics[topicName];
        topic.partitions.forEach(p => p.assignedConsumerId = null);
    }

    // Perform assignments for each Consumer Group
    for (let groupName in state.consumerGroups) {
        const group = state.consumerGroups[groupName];
        const activeConsumers = group.consumers.filter(c => c.active);

        // Reset assignments on consumer objects
        group.consumers.forEach(c => c.assignedPartitions = []);

        if (activeConsumers.length === 0) continue;

        // Distribute partitions of ALL topics to the active consumers in this group
        for (let topicName in state.topics) {
            const topic = state.topics[topicName];
            const partitions = topic.partitions;

            // Distribute partitions evenly (Range/Round-robin assignment)
            partitions.forEach((partition, index) => {
                const consumerIndex = index % activeConsumers.length;
                const assignedConsumer = activeConsumers[consumerIndex];

                assignedConsumer.assignedPartitions.push({
                    topicName: topicName,
                    partitionId: partition.id
                });
                partition.assignedConsumerId = assignedConsumer.id;
            });
        }
    }

    // Refresh UI to display new assignments
    renderBrokerPartitions();
    renderConsumerGroups();
}

// Send message pipeline
function produceMessage(topicName, key, value) {
    const topic = state.topics[topicName];
    if (!topic) return;

    // 1. Determine target partition
    const partitionId = getPartitionForKey(key, topic.partitions.length);
    const partition = topic.partitions[partitionId];

    // 2. Append message to partition
    const msg = partition.append(key, value);
    state.stats.produced++;
    updateStatsUI();

    // 3. Log to Producer panel
    logToProducer(`Topic: ${topicName} | Key: ${key || 'null'} | Msg: ${value}`);

    // 4. Update broker log DOM
    renderBrokerPartitions();

    // Find if a consumer is assigned to this partition
    const assignedConsumerId = partition.assignedConsumerId;
    let assignedConsumer = null;

    if (assignedConsumerId) {
        for (let groupName in state.consumerGroups) {
            const match = state.consumerGroups[groupName].consumers.find(c => c.id === assignedConsumerId);
            if (match && match.active) {
                assignedConsumer = match;
                break;
            }
        }
    }

    // 5. Trigger CSS Flying Animation
    animateMessageFlow(partitionId, assignedConsumer, msg);
}

// Simulates consumer receiving message
function consumeMessage(consumer, topicName, partitionId, msg) {
    // Increment read offset for this consumer
    const key = `${topicName}-${partitionId}`;
    consumer.readOffsets[key] = msg.offset + 1;

    state.stats.consumed++;
    updateStatsUI();

    // Log to consumer panel
    logToConsumer(consumer.name, consumer.group, `[Offset ${msg.offset}] Key: ${msg.key || 'None'} | Val: ${msg.value}`);

    // Update Consumer list UI to reflect updated offsets
    renderConsumerGroups();
    
    // Highlight the partition offset log block briefly as read
    const partitionCard = document.querySelector(`.partition-card[data-partition-id="${partitionId}"]`);
    if (partitionCard) {
        const msgBlock = partitionCard.querySelector(`.message-block[data-offset="${msg.offset}"]`);
        if (msgBlock) {
            msgBlock.classList.add('new-flash');
            setTimeout(() => msgBlock.classList.remove('new-flash'), 1000);
        }
    }
}

// --- 5. UI RENDERING & BINDINGS ---

function updateStatsUI() {
    document.querySelector('#stat-topics .stat-value').innerText = Object.keys(state.topics).length;
    let partitionCount = 0;
    for (let t in state.topics) {
        partitionCount += state.topics[t].partitions.length;
    }
    document.querySelector('#stat-partitions .stat-value').innerText = partitionCount;
    document.querySelector('#stat-produced .stat-value').innerText = state.stats.produced;
    document.querySelector('#stat-consumed .stat-value').innerText = state.stats.consumed;
}

function logToProducer(text) {
    const list = document.getElementById('producer-log-list');
    const emptyMsg = list.querySelector('.empty-log-msg');
    if (emptyMsg) emptyMsg.remove();

    const item = document.createElement('div');
    item.className = 'log-item sent';
    item.innerHTML = `
        <div class="log-meta"><span>${new Date().toLocaleTimeString()}</span></div>
        <div class="log-body">${text}</div>
    `;
    list.prepend(item);

    // Caps logs to 25 items
    if (list.children.length > 25) {
        list.removeChild(list.lastChild);
    }
}

function logToConsumer(consumerName, group, text) {
    const list = document.getElementById('consumer-log-list');
    const emptyMsg = list.querySelector('.empty-log-msg');
    if (emptyMsg) emptyMsg.remove();

    const item = document.createElement('div');
    item.className = 'log-item received';
    item.innerHTML = `
        <div class="log-meta">
            <span>${new Date().toLocaleTimeString()}</span>
            <span>${consumerName} (${group})</span>
        </div>
        <div class="log-body">${text}</div>
    `;
    list.prepend(item);

    // Caps logs to 25 items
    if (list.children.length > 25) {
        list.removeChild(list.lastChild);
    }
}

// Renders topic tabs on the Broker
function renderTopicTabs() {
    const container = document.getElementById('broker-topic-tabs');
    container.innerHTML = '';

    const select = document.getElementById('producer-topic-select');
    select.innerHTML = '';

    for (let topicName in state.topics) {
        const topic = state.topics[topicName];

        // 1. Create tab
        const tab = document.createElement('div');
        tab.className = `topic-tab ${topicName === state.activeTopic ? 'active' : ''}`;
        tab.innerHTML = `
            <i class="fa-solid fa-tags text-purple"></i>
            <span>${topicName}</span>
            <span class="btn-delete-tab" data-topic="${topicName}"><i class="fa-solid fa-xmark"></i></span>
        `;
        tab.addEventListener('click', (e) => {
            if (e.target.closest('.btn-delete-tab')) {
                deleteTopic(topicName);
                return;
            }
            state.activeTopic = topicName;
            renderTopicTabs();
            renderBrokerPartitions();
        });
        container.appendChild(tab);

        // 2. Populate producer select field
        const option = document.createElement('option');
        option.value = topicName;
        option.innerText = topicName;
        if (topicName === state.activeTopic) option.selected = true;
        select.appendChild(option);
    }

    if (Object.keys(state.topics).length === 0) {
        container.innerHTML = `<div class="empty-broker-msg">No active topics. Create one above!</div>`;
    }
}

// Renders Partition Columns for the currently active Topic
function renderBrokerPartitions() {
    const container = document.getElementById('partitions-viewer');
    container.innerHTML = '';

    const topic = state.topics[state.activeTopic];
    if (!topic) {
        container.innerHTML = `<div class="empty-broker-msg">Select or create a Topic to view partition logs.</div>`;
        return;
    }

    topic.partitions.forEach(partition => {
        const card = document.createElement('div');
        card.className = `partition-card ${partition.assignedConsumerId ? 'assigned' : ''}`;
        card.setAttribute('data-partition-id', partition.id);

        // Header info
        let consumerName = 'Unassigned';
        if (partition.assignedConsumerId) {
            for (let g in state.consumerGroups) {
                const c = state.consumerGroups[g].consumers.find(cons => cons.id === partition.assignedConsumerId);
                if (c) {
                    consumerName = `${c.name} (${c.group})`;
                    break;
                }
            }
        }

        card.innerHTML = `
            <div class="partition-card-header">
                <div class="partition-title">Partition ${partition.id}</div>
                <div class="partition-assignment">
                    <i class="fa-solid ${partition.assignedConsumerId ? 'fa-link text-green' : 'fa-link-slash text-muted'}"></i>
                    <span>${consumerName}</span>
                </div>
            </div>
            <div class="partition-log"></div>
        `;

        const logContainer = card.querySelector('.partition-log');

        if (partition.messages.length === 0) {
            logContainer.innerHTML = `<div class="empty-log-msg" style="font-size:0.7rem;">Empty log</div>`;
        } else {
            // Render offsets (ordered list, latest at bottom, CSS reverses layout to show bottom scrolling)
            partition.messages.forEach(msg => {
                const block = document.createElement('div');
                block.className = 'message-block';
                block.setAttribute('data-offset', msg.offset);
                block.innerHTML = `
                    <div class="message-block-header">
                        <span class="message-offset">Offset ${msg.offset}</span>
                        <span class="message-key">${msg.key ? 'Key: ' + msg.key : 'No Key'}</span>
                    </div>
                    <div class="message-val">${msg.value}</div>
                `;
                logContainer.appendChild(block);
            });
        }

        container.appendChild(card);
    });
}

// Renders Consumer Groups and consumer elements
function renderConsumerGroups() {
    const container = document.getElementById('consumer-groups-list');
    container.innerHTML = '';

    for (let groupName in state.consumerGroups) {
        const group = state.consumerGroups[groupName];

        const groupCard = document.createElement('div');
        groupCard.className = 'consumer-group-card';
        groupCard.innerHTML = `
            <div class="consumer-group-header">
                <span>Group: ${groupName}</span>
                <span class="consumer-group-badge">${group.consumers.length} consumers</span>
            </div>
            <div class="consumer-list" id="consumers-list-${groupName}"></div>
        `;

        const listContainer = groupCard.querySelector(`#consumers-list-${groupName}`);

        if (group.consumers.length === 0) {
            listContainer.innerHTML = `<div class="empty-log-msg" style="font-size:0.7rem; padding:0.5rem 0;">No active consumers.</div>`;
        } else {
            group.consumers.forEach(consumer => {
                const item = document.createElement('div');
                item.className = `consumer-item ${consumer.active ? '' : 'paused'}`;
                item.setAttribute('data-consumer-id', consumer.id);

                // Build assignment textual string
                let assignmentsText = 'Assigned: None';
                if (consumer.active && consumer.assignedPartitions.length > 0) {
                    const parts = consumer.assignedPartitions.map(p => `P${p.partitionId}`).join(', ');
                    assignmentsText = `Assigned: ${parts}`;
                } else if (!consumer.active) {
                    assignmentsText = 'Offline (Paused)';
                }

                item.innerHTML = `
                    <div class="consumer-item-left">
                        <div class="consumer-item-name">${consumer.name}</div>
                        <div class="consumer-item-assignments">${assignmentsText}</div>
                    </div>
                    <div class="consumer-actions">
                        <button class="btn-icon-only btn-pause-consumer" title="${consumer.active ? 'Pause Consumer' : 'Resume Consumer'}">
                            <i class="fa-solid ${consumer.active ? 'fa-pause' : 'fa-play'}"></i>
                        </button>
                        <button class="btn-icon-only btn-delete-consumer" title="Remove Consumer">
                            <i class="fa-solid fa-trash"></i>
                        </button>
                    </div>
                `;

                // Add button listeners
                item.querySelector('.btn-pause-consumer').addEventListener('click', () => {
                    consumer.active = !consumer.active;
                    triggerRebalance();
                });

                item.querySelector('.btn-delete-consumer').addEventListener('click', () => {
                    deleteConsumer(groupName, consumer.id);
                });

                listContainer.appendChild(item);
            });
        }

        container.appendChild(groupCard);
    }
}

// Delete consumer and rebalance
function deleteConsumer(groupName, consumerId) {
    const group = state.consumerGroups[groupName];
    if (group) {
        group.consumers = group.consumers.filter(c => c.id !== consumerId);
        triggerRebalance();
    }
}

// Delete Topic
function deleteTopic(topicName) {
    delete state.topics[topicName];
    // Set fallback active topic if deleted current
    if (state.activeTopic === topicName) {
        state.activeTopic = Object.keys(state.topics)[0] || '';
    }
    updateStatsUI();
    renderTopicTabs();
    triggerRebalance();
}

// --- 6. FLYING MESSAGE BUBBLE ANIMATION ---

function animateMessageFlow(partitionId, consumer, msgObj) {
    const overlay = document.getElementById('animation-overlay');
    
    // Find producer button position (Start Position)
    const btnSend = document.getElementById('btn-send-message');
    const startRect = btnSend.getBoundingClientRect();
    const startX = startRect.left + startRect.width / 2;
    const startY = startRect.top + startRect.height / 2;

    // Find partition card header position (Step 1 Target)
    const partitionCard = document.querySelector(`.partition-card[data-partition-id="${partitionId}"]`);
    if (!partitionCard) return;
    const partRect = partitionCard.getBoundingClientRect();
    const midX = partRect.left + partRect.width / 2;
    const midY = partRect.top + 60; // top header region

    // Create flying message bubble
    const bubble = document.createElement('div');
    bubble.className = 'flying-message';
    bubble.style.left = `${startX}px`;
    bubble.style.top = `${startY}px`;
    bubble.innerHTML = `<span class="flying-message-inner">${msgObj.key ? 'K' : 'V'}</span>`;
    overlay.appendChild(bubble);

    // Phase 1: Fly from Producer to Broker Partition
    setTimeout(() => {
        bubble.style.transform = `translate(${midX - startX}px, ${midY - startY}px) scale(1.3)`;
    }, 50);

    // Phase 2: Land on Partition and (optionally) fly to Consumer
    setTimeout(() => {
        bubble.style.transform = `translate(${midX - startX}px, ${midY - startY + 50}px) scale(0.8)`;
        bubble.style.opacity = '0.7';

        // Flash partition card brief
        partitionCard.classList.add('new-flash');
        setTimeout(() => partitionCard.classList.remove('new-flash'), 400);

        if (consumer && consumer.active) {
            // Find consumer list element position (Step 2 Target)
            const consumerItem = document.querySelector(`.consumer-item[data-consumer-id="${consumer.id}"]`);
            if (consumerItem) {
                const consRect = consumerItem.getBoundingClientRect();
                const endX = consRect.left + consRect.width / 2;
                const endY = consRect.top + consRect.height / 2;

                // Create second stage animation
                setTimeout(() => {
                    bubble.style.opacity = '1';
                    bubble.style.transform = `translate(${endX - startX}px, ${endY - startY}px) scale(1.2)`;
                    bubble.style.backgroundColor = 'var(--color-green)';
                    bubble.style.boxShadow = '0 0 12px var(--color-green)';
                }, 200);

                // Consume on arrival
                setTimeout(() => {
                    consumeMessage(consumer, state.activeTopic, partitionId, msgObj);
                    bubble.remove();
                }, 800);
                return;
            }
        }

        // If no consumer or consumer offline, bubble just fades away
        setTimeout(() => {
            bubble.remove();
        }, 300);

    }, 650);
}

// --- 7. HUD EDUCATION CONTROLS ---

function logHUDEvent(term, text) {
    // Select the tag
    document.querySelectorAll('.term-tag').forEach(tag => {
        if (tag.getAttribute('data-term') === term) {
            tag.classList.add('active');
        } else {
            tag.classList.remove('active');
        }
    });

    const explContainer = document.getElementById('hud-explanation');
    explContainer.innerHTML = text;
    explContainer.style.borderColor = 'rgba(168, 85, 247, 0.4)';
    setTimeout(() => {
        explContainer.style.borderColor = 'rgba(255, 255, 255, 0.03)';
    }, 1000);
}

function bindHUDControls() {
    document.querySelectorAll('.term-tag').forEach(tag => {
        tag.addEventListener('click', () => {
            const term = tag.getAttribute('data-term');
            document.querySelectorAll('.term-tag').forEach(t => t.classList.remove('active'));
            tag.classList.add('active');
            
            if (hudDictionary[term]) {
                document.getElementById('hud-explanation').innerHTML = hudDictionary[term];
            }
        });
    });
}

// --- 7.5 CONCEPT LEVELS LOGIC (BASIC -> ADVANCED) ---

function applyLevelConstraints(level) {
    state.currentLevel = level;
    
    // Stop auto-producer to avoid background pollution during transitions
    const autoToggle = document.getElementById('auto-produce-toggle');
    if (autoToggle) {
        autoToggle.checked = false;
        if (state.autoProduceTimer) {
            clearInterval(state.autoProduceTimer);
            state.autoProduceTimer = null;
        }
    }

    // Toggle active classes on level buttons
    document.querySelectorAll('.level-btn').forEach(btn => {
        if (parseInt(btn.getAttribute('data-level')) === level) {
            btn.classList.add('active');
        } else {
            btn.classList.remove('active');
        }
    });

    const keyField = document.getElementById('producer-key').closest('.form-field');
    const topicPartitionsSelect = document.getElementById('new-topic-partitions').closest('.select-wrapper');
    const createConsumerSection = document.getElementById('btn-create-consumer').closest('.control-group');

    if (level === 1) {
        // LEVEL 1: BASIC
        state.topics = {
            'simple-topic': new Topic('simple-topic', 1)
        };
        state.activeTopic = 'simple-topic';
        
        state.consumerGroups['group-alpha'].consumers = [
            new Consumer('c-1', 'simple-consumer', 'group-alpha')
        ];
        state.consumerGroups['group-beta'].consumers = [];

        keyField.classList.add('disabled-level-element');
        topicPartitionsSelect.classList.add('disabled-level-element');
        createConsumerSection.classList.add('disabled-level-element');

        logHUDEvent('topic', `<strong>Level 1: Basic Pub/Sub</strong><br>We've simplified the setup to 1 partition and 1 consumer. Messages flow sequentially from the Producer into Partition 0 (the log) at incremental <strong>Offsets</strong>, and are read by a single consumer. Hashing is disabled since there is only one partition.`);
    } 
    else if (level === 2) {
        // LEVEL 2: INTERMEDIATE
        state.topics = {
            'partitioned-topic': new Topic('partitioned-topic', 3)
        };
        state.activeTopic = 'partitioned-topic';

        state.consumerGroups['group-alpha'].consumers = [
            new Consumer('c-1', 'single-consumer', 'group-alpha')
        ];
        state.consumerGroups['group-beta'].consumers = [];

        keyField.classList.remove('disabled-level-element');
        topicPartitionsSelect.classList.remove('disabled-level-element');
        createConsumerSection.classList.add('disabled-level-element');

        logHUDEvent('partition', `<strong>Level 2: Partitions & Hashing Keys</strong><br>Now we have 3 partitions! Write messages with custom <strong>Keys</strong>. Notice how messages with the <em>same key</em> always go to the <em>same partition</em>, ensuring order. Messages without keys are distributed randomly.`);
    } 
    else {
        // LEVEL 3: ADVANCED
        state.topics = {
            'orders-topic': new Topic('orders-topic', 3),
            'logs-topic': new Topic('logs-topic', 2)
        };
        state.activeTopic = 'orders-topic';

        state.consumerCounter = 3;
        state.consumerGroups['group-alpha'].consumers = [
            new Consumer('c-1', 'worker-node-1', 'group-alpha'),
            new Consumer('c-2', 'worker-node-2', 'group-alpha')
        ];
        state.consumerGroups['group-beta'].consumers = [
            new Consumer('c-3', 'analytics-worker', 'group-beta')
        ];

        keyField.classList.remove('disabled-level-element');
        topicPartitionsSelect.classList.remove('disabled-level-element');
        createConsumerSection.classList.remove('disabled-level-element');

        logHUDEvent('consumer', `<strong>Level 3: Consumer Groups & Rebalancing</strong><br>Full features active. Create custom topics, add multiple consumers, assign them to group-alpha or group-beta, or pause them to observe partition <strong>Rebalancing</strong> and parallel reading!`);
    }

    updateStatsUI();
    renderTopicTabs();
    triggerRebalance();
}

// --- 8. INITIALIZATION & SETUP ---

function init() {
    // 1. Bind level select buttons
    document.querySelectorAll('.level-btn').forEach(btn => {
        btn.addEventListener('click', () => {
            const lvl = parseInt(btn.getAttribute('data-level'));
            applyLevelConstraints(lvl);
        });
    });

    // 2. Bind event listeners
    
    // Create Topic Button
    document.getElementById('btn-create-topic').addEventListener('click', () => {
        const nameInput = document.getElementById('new-topic-name');
        const name = nameInput.value.trim().replace(/\s+/g, '-');
        const partitionsCount = parseInt(document.getElementById('new-topic-partitions').value);

        if (!name) {
            alert('Please enter a topic name.');
            return;
        }
        if (state.topics[name]) {
            alert('A topic with this name already exists.');
            return;
        }

        // Enforce partition count to 1 for level 1
        const actualPartitions = state.currentLevel === 1 ? 1 : partitionsCount;

        state.topics[name] = new Topic(name, actualPartitions);
        state.activeTopic = name;
        
        nameInput.value = '';
        logHUDEvent('topic', `<strong>Created topic:</strong> <code>${name}</code> with <code>${actualPartitions}</code> partitions. Creating topics dynamically allocates storage files (partitions) on the broker.`);
        
        updateStatsUI();
        renderTopicTabs();
        triggerRebalance();
    });

    // Create Consumer Button
    document.getElementById('btn-create-consumer').addEventListener('click', () => {
        const nameInput = document.getElementById('new-consumer-name');
        const groupSelect = document.getElementById('new-consumer-group');
        
        let name = nameInput.value.trim();
        const group = groupSelect.value;

        if (!name) {
            name = `worker-${Math.floor(Math.random() * 1000)}`;
        }

        state.consumerCounter++;
        const newCons = new Consumer(`c-${state.consumerCounter}`, name, group);
        state.consumerGroups[group].consumers.push(newCons);

        nameInput.value = '';
        logHUDEvent('consumer', `<strong>Added consumer:</strong> <code>${name}</code> joined consumer group <code>${group}</code>. Joining a group triggers a partition rebalance to reassign topics.`);
        
        triggerRebalance();
    });

    // Send Message Button
    document.getElementById('btn-send-message').addEventListener('click', () => {
        const keyInput = document.getElementById('producer-key');
        // Ignore key at level 1
        const key = state.currentLevel === 1 ? '' : keyInput.value.trim();
        let value = document.getElementById('producer-value').value.trim();

        if (!value) {
            value = JSON.stringify({ item: "book", qty: Math.floor(Math.random() * 5) + 1, price: 15.99 });
        }

        logHUDEvent('producer', `<strong>Published Message:</strong> Key: <code>${key || 'null'}</code>. Kafka hashes the key to send this message to a specific partition log.`);
        produceMessage(state.activeTopic, key, value);
    });

    // Auto Produce Stream Toggle
    const autoToggle = document.getElementById('auto-produce-toggle');
    const autoSpeed = document.getElementById('auto-produce-speed');
    const speedVal = document.getElementById('speed-val');

    autoSpeed.addEventListener('input', () => {
        speedVal.innerText = autoSpeed.value;
        if (state.autoProduceTimer) {
            stopAutoProducer();
            startAutoProducer(parseInt(autoSpeed.value));
        }
    });

    autoToggle.addEventListener('change', () => {
        if (autoToggle.checked) {
            startAutoProducer(parseInt(autoSpeed.value));
            logHUDEvent('producer', `<strong>Auto-Producer Stream Started:</strong> Emitting random payloads continuously. Observe how partitions receive messages based on keys vs. round-robin.`);
        } else {
            stopAutoProducer();
        }
    });

    function startAutoProducer(interval) {
        const randomItems = ["iPhone", "MacBook", "Coffee", "Desk Lamp", "Headphones", "Keyboard"];
        const keys = ["usr_10", "usr_25", "usr_42", "usr_99", "", ""]; // Empty keys trigger round-robin

        state.autoProduceTimer = setInterval(() => {
            const randomItem = randomItems[Math.floor(Math.random() * randomItems.length)];
            // Ignore key at level 1
            const randomKey = state.currentLevel === 1 ? '' : keys[Math.floor(Math.random() * keys.length)];
            const randomVal = JSON.stringify({
                item: randomItem,
                qty: Math.floor(Math.random() * 3) + 1,
                price: parseFloat((Math.random() * 500 + 10).toFixed(2))
            });
            produceMessage(state.activeTopic, randomKey, randomVal);
        }, interval);
    }

    function stopAutoProducer() {
        if (state.autoProduceTimer) {
            clearInterval(state.autoProduceTimer);
            state.autoProduceTimer = null;
        }
    }

    // Initialize HUD Guide Clicking
    bindHUDControls();

    // 3. Set Initial Level (Level 1)
    applyLevelConstraints(1);
}

// Run Initializer
window.onload = init;
