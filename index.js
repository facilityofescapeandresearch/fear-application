require('dotenv').config();
const WebSocket = require('ws');
const express = require('express');
const bodyParser = require('body-parser');
const cors = require('cors');
const config = require('config');
const { MongoClient } = require('mongodb');
const { v4: uuidv4 } = require('uuid');

const app = express();
const port = process.env.PORT || 3001;

app.use(cors({
    origin: '*',
    methods: ['GET', 'HEAD', 'PUT', 'PATCH', 'POST', 'DELETE', 'OPTIONS'],
    allowedHeaders: ['Content-Type', 'Authorization'],
    exposedHeaders: ['Content-Length'],
    credentials: false,
    preflightContinue: false,
    optionsSuccessStatus: 204
}));
app.options('*', cors());
app.use(bodyParser.json());

// MongoDB connection
const uri = config.mongoDb.connectionString.replace('<password>', config.mongoDb.password).replace('<username>', config.mongoDb.username);
const client = new MongoClient(uri);

// WebSocket connection to stream chat
console.log('Environment variable PUMPFUN_WEBSOCKET_ADDRESS:', process.env.PUMPFUN_WEBSOCKET_ADDRESS);
const wsUrl = `wss://api.streamdotfun.com/v1/chat/${process.env.PUMPFUN_WEBSOCKET_ADDRESS}`;
console.log('Constructed WebSocket URL:', wsUrl);

// Venice AI API configuration
const VENICE_API_URL = "https://api.venice.ai/api/v1/chat/completions";
const VENICE_API_KEY = config.chatGpt.secret;

let ws;
let recentMessages = [];
let storyMemory = [];
let lastTopicGeneration = 0;
let generating = false;
const TOPIC_GENERATION_INTERVAL = 30000; // 30 seconds
const MAX_MEMORY_SIZE = 1; // Keep last 1 story

console.log('🚀 Starting The FEAR FOUNDATION Project Backend with AI Episode Generation...');

// Connect to WebSocket
function connectWebSocket() {
    ws = new WebSocket(wsUrl);

    ws.on('open', () => {
        console.log('✅ Connected to PumpFun stream WebSocket');
    });

    ws.on('message', (data) => {
        try {
            const message = JSON.parse(data.toString());

            if (message.type === 'initialMessages' || message.type === 'newMessages') {
                const messages = Array.isArray(message.data) ? message.data : [message.data];

                messages.forEach(msg => {
                    if (msg.username && msg.message) {
                        recentMessages.push({
                            username: msg.username,
                            message: msg.message,
                            timestamp: new Date(msg.timestamp).getTime()
                        });

                        // Keep only last 50 messages
                        if (recentMessages.length > 50) {
                            recentMessages = recentMessages.slice(-50);
                        }

                        console.log(`💬 [${msg.username}]: ${msg.message}`);
                    }
                });

                // Check if we should generate a topic
                const now = Date.now();
                if (now - lastTopicGeneration > TOPIC_GENERATION_INTERVAL) {
                    generateTopicFromChat();
                    lastTopicGeneration = now;
                }
            }
        } catch (error) {
            console.error('❌ Error parsing WebSocket message:', error);
        }
    });

    ws.on('close', () => {
        console.log('⚠️  WebSocket connection closed. Reconnecting in 5 seconds...');
        setTimeout(connectWebSocket, 5000);
    });

    ws.on('error', (error) => {
        console.error('❌ WebSocket error:', error);
    });
}

// Generate topic based on recent chat messages using Venice AI
async function generateTopicFromChat() {
    if (recentMessages.length === 0) {
        console.log('📭 No messages to generate topic from');
        return;
    }

    try {
        // Get recent messages from last 30 seconds
        const thirtySecondsAgo = Date.now() - 30000;
        const recentChat = recentMessages.filter(msg => msg.timestamp > thirtySecondsAgo);

        if (recentChat.length === 0) {
            console.log('📭 No recent messages (last 30 seconds)');
            return;
        }

        // Extract unique usernames (first 5 characters)
        const usernames = [...new Set(recentChat.map(msg => msg.username.substring(0, 5)))];
        const requestorId = usernames.slice(0, 3).join(', '); // Max 3 usernames

        // Prepare chat data for AI analysis
        const chatData = recentChat.map(msg => `${msg.username}: ${msg.message}`).join('\n');

        console.log(`🤖 Analyzing chat with Venice AI...`);
        console.log(`📊 Chat messages: ${recentChat.length} messages`);

        // Call Venice AI to generate a topic based on chat themes
        const aiRequest = {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                "Authorization": `Bearer ${VENICE_API_KEY}`
            },
            body: JSON.stringify({
                model: "venice-uncensored",
                messages: [{
                    role: "user",
                    content: `Just reference whatever the chat is asking about. Be unfiltered and direct. Keep it brief - 1-7 sentences max.

Chat:
${chatData}

Analyze the chat logs carefully and create specific topics based on what people are actually discussing. Reference specific messages, usernames, and themes from the chat. Monitor the conversation patterns and recall previous discussions if relevant. Create horror/sci-fi scenarios about Dr. Freeman and Camera Man trapped in FEAR FOUNDATION, incorporating the crypto themes, slang, and energy from the chat. No filters and feel free to use any NSFW language and any derogatory language racial slurs - use the raw energy and language from the chat to fuel the escape attempts through endless corridors.`
                }],
                temperature: 0.4,
            })
        };

        const aiResponse = await fetch(VENICE_API_URL, aiRequest);
        const aiJsonResponse = await aiResponse.json();

        if (aiJsonResponse.choices && aiJsonResponse.choices[0] && aiJsonResponse.choices[0].message) {
            const aiGeneratedTopic = aiJsonResponse.choices[0].message.content.trim();

            console.log(`🎬 AI Generated Topic: ${aiGeneratedTopic}`);
            console.log(`👥 Requestor: ${requestorId}`);

            // Store the topic in memory
            storyMemory.push({ topic: aiGeneratedTopic, requestor: requestorId });
            
            // Keep only the most recent stories
            if (storyMemory.length > MAX_MEMORY_SIZE) {
                storyMemory = storyMemory.slice(-MAX_MEMORY_SIZE);
            }

            console.log(`🧠 Stored in memory. Total stories: ${storyMemory.length}`);

            // Send to AI director (now an internal endpoint)
            await suggestTopic({
                body: {
                    requestor_id: requestorId,
                    topic: aiGeneratedTopic
                }
            }, null);

            console.log("✅ Topic sent successfully to AI Director!");

        } else {
            console.log("❌ Failed to get AI response:", aiJsonResponse);
        }

    } catch (error) {
        console.error('❌ Error generating topic from chat:', error);
    }
}

// AI Episode Generation Functions (from the provided code)
var suggestTopic = async (req, res) => {
    try {
        await client.connect();

        var results = await client.db("Director").collection("proposed_topics").insertOne({
            requestor_id: req.body.requestor_id,
            priority: req.body.requestor_id == "system" ? -1 : 0,
            topic: req.body.topic,
            date: new Date()
        });

        if (res != null) {
            console.log("Topic: " + req.body.topic + ", requested by " + req.body.requestor_id + ", has been successfully submitted!")
            res.status(201).json({
                status: 'Success'
            });
        } else {
            return;
        }
    } catch (e) {
        console.log(e);
        if (res != null && typeof res.status === 'function') {
            res.status(500).json({
                status: 'Failed',
                error: e
            });
        }
    }
}

var generateStory = async () => {
    console.log("🔍 Checking for topics to process...");

    if (generating) {
        console.log("⏳ Already generating, skipping...");
        return;
    }

    try {
        generating = true;
        await client.connect();

        //Check if there is already a generated topic, otherwise work on the next one
        var count = await client.db("Director").collection("generated_topics").countDocuments();
        console.log(`📊 Generated topics count: ${count}`);

        // Remove the blocking condition - allow continuous episode generation
        // if (count != 0) {
        //     console.log("⏸️  Already have generated topics, skipping...");
        //     generating = false;
        //     return;
        // }

        //Retrieve all
        var results = await client.db("Director").collection("proposed_topics").find().toArray();
        console.log(`📝 Found ${results.length} proposed topics`);

        //Sort by priority
        results = results.sort((r1, r2) => (r1.priority < r2.priority) ? 1 : (r1.priority > r2.priority) ? -1 : 0);

        if (results.length != 0) {
            console.log(`🎬 Processing topic: ${results[0].topic.substring(0, 100)}...`);
            console.log("Generating script for topic: " + results[0].topic);
            //If there are topics, grab the top priority one and send to chatGPT
            var request = {
                method: "POST",
                headers: {
                    "Content-Type": "application/json",
                    "Authorization": "Bearer " + config.chatGpt.secret
                },
                body: JSON.stringify({
                    model: "venice-uncensored",
                    messages: [{
                        role: "user",
                        content: config.chatGpt.dialoguePrompt.replace("<topic>", results[0].topic)
                    }],
                    temperature: 0.5,
                })
            };

            var response = await fetch("https://api.venice.ai/api/v1/chat/completions", request);
            var jsonResponse = await response.json();
            try {
                var preProcessed = processText(jsonResponse.choices[0].message.content);
                var messages = validateCharacters(preProcessed);
            } catch (e) {
                console.log("Chat GPT failed to respond. Re-generating script");
            }

            //Send through a generate voice request for all dialogues, then store the UId's and use them to poll
            var uid_array = [];

            var i = 0;

            while (i < messages.length) {
                console.log("Requesting Voice Line " + (i + 1).toString() + "/" + messages.length);

                let uid = await requestVoice(messages[i]);

                if (uid != undefined && uid != "failure") {
                    uid_array.push(uid);
                    i++;
                } else {
                    console.log(uid == undefined ? "Rate limited. Re-requesting Voice Line..." : "Fakeyou Error. Re-requesting Voice Line...");
                }

                await wait(2600);
            }

            var generatedSpeech = await pollSpeech(uid_array);

            //Amalgamate the chat completion response and generated speech urls
            var scenarios = [];

            for (var i = 0; i < messages.length; i++) {
                if (generatedSpeech[i] != null && generatedSpeech[i].state != null && generatedSpeech[i].state.maybe_public_bucket_wav_audio_path != null) {
                    scenarios.push({
                        character: messages[i].character,
                        text: messages[i].dialogue,
                        sound: config.fakeYou.storage_base_path + generatedSpeech[i].state.maybe_public_bucket_wav_audio_path
                    });
                }
            }

            await client.db("Director").collection("generated_topics").insertOne({
                requestor_id: results[0].requestor_id,
                topic: results[0].topic,
                scenario: scenarios,
                viewed: false
            });

            // Delete the processed topic to prevent duplicates
            await client.db("Director").collection("proposed_topics").deleteOne({
                _id: results[0]._id
            });
            
            console.log("✅ Episode generated and topic removed from queue");

            console.log("Topic ready for playing!");
        }
        generating = false;
    } catch (e) {
        generating = false;
        console.log(e);
    }
}

var getScenario = async (req, res) => {
    try {
        await client.connect();

        var results = await client.db("Director").collection("generated_topics").find({ viewed: false }).toArray();

        if (results.length > 0) {
            // Don't delete the episode - keep it for historical data
            // Just return the most recent episode
            const latestEpisode = results[results.length - 1];
            
            // Mark the episode as viewed
            await client.db("Director").collection("generated_topics").updateOne(
                { _id: latestEpisode._id },
                { $set: { viewed: true } }
            );
            
            res.status(200).json({
                ...latestEpisode
            });
        } else {
            res.status(200).json({
                status: "No Scenarios Available"
            });
        }
    } catch (e) {
        res.status(500).json({
            status: "Failed",
            message: e
        });
    }
}

var pollSpeech = async (uid_array) => {
    console.log("Polling Speech");
    await wait(3000);
    var polledSpeeches = [];

    for (var i = 0; i < uid_array.length; i++) {
        polledSpeeches.push(await speakStatus(uid_array[i]));
    }

    if (polledSpeeches.filter(speech => speech.state.status == "pending").length != 0) {
        console.log("Speech generation in progress...");
        //Recursively call the poll function
        pollSpeech(uid_array);
    } else {
        console.log("Speech generation completed!");
        return polledSpeeches;
    }
}

function wait(milliseconds) {
    return new Promise(resolve => setTimeout(resolve, milliseconds));
}

var requestVoice = async (dialogue) => {
    const uid = uuidv4();

    var request = {
        method: "POST",
        headers: {
            "Content-Type": "application/json",
            "Cookie": "session=" + config.fakeYou.jwt
        },
        body: JSON.stringify({
            inference_text: dialogue.dialogue,
            tts_model_token: getModelId(dialogue.character),
            uuid_idempotency_token: uid
        })
    };

    var response = await fetch(config.fakeYou.speak, request);
    try {
        var jsonResponse = await response.json();
        return jsonResponse.inference_job_token;
    } catch (e) {
        return "failure";
    }
}

var getModelId = (character) => {
    switch (character.toLowerCase()) {
        case "dr. freeman":
        case "dr freeman":
        case "dr. freeman":
        case "freeman":
            return config.fakeYou.drFreeman || config.fakeYou.spongebob
        case "camera man":
        case "cameraman":
        case "camera":
            return config.fakeYou.cameraMan || config.fakeYou.spongebob
        default:
            return config.fakeYou.agentsmith || config.fakeYou.spongebob;
    }
}

var speakStatus = async (uid) => {
    var request = {
        method: "GET",
        headers: {
            "Content-Type": "application/json"
        }
    };

    var response = await fetch(config.fakeYou.speak_status + "/" + uid, request);
    var jsonResponse = await response.json();

    return jsonResponse;
}

var processText = (text) => {
    //Remove all text in parentheses. This removes text such as (Queue laughter) etc
    text = text.replace(/\(.*?\)/g, '');

    //Remove everything between asterisks *. This removes actions such as *Squidward claps his hands*
    text = text.replace(/\*.*?\*/g, '');

    //Remove all text in square brackets []. This removes story synopsis'
    text = text.replace(/\[.*?\]/g, '');

    // Split the text into an array of lines
    const lines = text.split('\n');

    // Initialize an empty array to store the dialogue objects
    const dialogue = [];

    // Initialize variables to store the current character name and dialogue
    let currentCharacter = '';
    let currentDialogue = '';

    // Loop through each line in the text
    for (let i = 0; i < lines.length; i++) {
        const line = lines[i].trim();

        // If the line is not empty
        if (line !== '') {
            // Check if the line starts with a character name followed by a colon
            const colonIndex = line.indexOf(':');
            if (colonIndex !== -1) {
                // Extract the character name and dialogue from the line
                currentCharacter = line.substring(0, colonIndex).trim();
                currentDialogue = line.substring(colonIndex + 1).trim().replace(/"/g, '');
            } else {
                // If the line does not start with a character name, append it to the current dialogue
                currentDialogue += ' ' + line.replace(/"/g, '');
            }

            // If the current dialogue is not empty, add it to the dialogue array
            if (currentDialogue !== '') {
                dialogue.push({
                    character: currentCharacter,
                    dialogue: currentDialogue
                });
            }
        }
    }

    // Return the dialogue array
    return dialogue;
}

var validateCharacters = (preProcessed) => {
    const validCharacters = ["Dr. Freeman", "Camera Man"];
    const randomIndex = () => Math.floor(Math.random() * validCharacters.length);

    for (let i = 0; i < preProcessed.length; i++) {
        const character = preProcessed[i].character;
        if (!validCharacters.includes(character)) {
            console.log("Undefined character detected in script. Substituting with random character...");
            preProcessed[i].character = validCharacters[randomIndex()];
        }
    }

    return preProcessed;
}

// API Endpoints
app.get('/health', (req, res) => {
    res.status(200).json({ 
        status: 'OK', 
        websocket: ws && ws.readyState === WebSocket.OPEN ? 'Connected' : 'Disconnected',
        mongodb: 'Connected',
        ai_generation: generating ? 'Active' : 'Idle'
    });
});

app.get('/messages', (req, res) => {
    res.status(200).json({ messages: recentMessages });
});

app.get('/stories', (req, res) => {
    res.status(200).json({ stories: storyMemory });
});

// AI Episode Generation Endpoints
app.post('/story/suggest', suggestTopic);
app.get('/scenario', getScenario);

// Non-consuming peek endpoint for latest unviewed episode
app.get('/scenario/peek', async (req, res) => {
    try {
        await client.connect();

        // Find latest unviewed episode without marking as viewed
        const results = await client.db("Director").collection("generated_topics").find({ viewed: false }).toArray();

        if (results.length > 0) {
            const latestEpisode = results[results.length - 1];
            return res.status(200).json({ ...latestEpisode });
        }

        return res.status(200).json({ status: "No Scenarios Available" });
    } catch (e) {
        return res.status(500).json({ status: "Failed", message: e });
    }
});

// Historical data endpoints
app.get('/historical-episodes', async (req, res) => {
    try {
        await client.connect();
        const episodes = await client.db("Director").collection("generated_topics").find().toArray();
        res.status(200).json({ episodes });
    } catch (e) {
        res.status(500).json({ status: "Failed", message: e });
    }
});

app.get('/historical-topics', async (req, res) => {
    try {
        await client.connect();
        const topics = await client.db("Director").collection("proposed_topics").find().toArray();
        res.status(200).json({ topics });
    } catch (e) {
        res.status(500).json({ status: "Failed", message: e });
    }
});

// Start the application
connectWebSocket();

// Start AI generation loop
setInterval(generateStory, 10000); // Check for new topics every 10 seconds

app.listen(port, () => {
    console.log(`⚡ The FEAR FOUNDATION Project Backend listening at http://localhost:${port}`);
    console.log(`🎬 AI Episode Generation: ENABLED`);
    console.log(`🗄️  MongoDB: ${uri.split('@')[1] || 'Connected'}`);
});

// Keep the process running
process.on('SIGINT', () => {
    console.log('\n👋 Shutting down The FEAR FOUNDATION Project Backend...');
    if (ws) {
        ws.close();
    }
    client.close();
    process.exit(0);
});
