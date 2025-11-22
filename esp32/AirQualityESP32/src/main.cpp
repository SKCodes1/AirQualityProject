#include <WiFi.h>
#include <WiFiClientSecure.h>
#include <PubSubClient.h>
#include <DHT.h>
#include <Wire.h>
#include <Adafruit_GFX.h>
#include <Adafruit_SSD1306.h>
#include <ArduinoJson.h>

// Pin Definitions
#define DHTPIN 15
#define DHTTYPE DHT22
#define MQ_PIN 34

// OLED Display
#define SCREEN_WIDTH 128
#define SCREEN_HEIGHT 64
#define OLED_RESET -1

// WiFi credentials
const char* ssid = "Shamikaphone";
const char* password = "shamika1";

// AWS IoT Configuration
const char* aws_iot_endpoint = "";
const int aws_iot_port = 8883;
const char* client_id = "ESP32-AirQuality-Sensor1";

// AWS IoT Topics
const char* publish_topic = "airquality/sensor1/data";
const char* subscribe_topic = "airquality/sensor1/predictions";

// AWS Certificates (paste content from downloaded files)
// Root CA Certificate
const char* root_ca = R"EOF(

)EOF";

// Device Certificate
const char* device_cert = R"EOF(

)EOF";

// Private Key
const char* private_key = R"EOF(

)EOF";

// Initialize objects
WiFiClientSecure wifi_client;
PubSubClient mqtt_client(wifi_client);
DHT dht(DHTPIN, DHTTYPE);
Adafruit_SSD1306 display(SCREEN_WIDTH, SCREEN_HEIGHT, &Wire, OLED_RESET);

// Sensor variables
float temperature = 0;
float humidity = 0;
int airQuality = 0;
bool oledFound = false;
unsigned long lastPublish = 0;
const unsigned long publishInterval = 10000; // 10 seconds

// ML Prediction variables
String mlPrediction = "Waiting...";
float mlConfidence = 0.0;

// Forward declarations
void updateDisplay();
void setup_wifi();
void connect_aws_iot();

void setup_wifi() {
  Serial.println();
  Serial.print("Connecting to WiFi: ");
  Serial.println(ssid);
  
  WiFi.mode(WIFI_STA);
  WiFi.begin(ssid, password);
  
  int attempts = 0;
  while (WiFi.status() != WL_CONNECTED && attempts < 30) {
    delay(500);
    Serial.print(".");
    attempts++;
  }
  
  if (WiFi.status() == WL_CONNECTED) {
    Serial.println("\n✓ WiFi connected");
    Serial.print("  IP: ");
    Serial.println(WiFi.localIP());
  } else {
    Serial.println("\n✗ WiFi failed!");
  }
}

void updateDisplay() {
  if (!oledFound) return;
  
  display.clearDisplay();
  display.setTextSize(1);
  display.setTextColor(SSD1306_WHITE);
  
  // Title
  display.setCursor(0, 0);
  display.println("AWS IoT + ML");
  display.drawLine(0, 10, 128, 10, SSD1306_WHITE);
  
  // Sensor data - compact format
  display.setCursor(0, 13);
  display.print("T:");
  display.print(temperature, 1);
  display.print("C ");
  display.print("H:");
  display.print(humidity, 0);
  display.println("%");
  
  display.print("AQ:");
  display.println(airQuality);
  
  // Separator line
  display.drawLine(0, 32, 128, 32, SSD1306_WHITE);
  
  // ML Prediction header
  display.setCursor(0, 35);
  display.println("AWS Prediction:");
  
  // Prediction result - larger text
  display.setTextSize(2);
  display.setCursor(0, 46);
  display.print(mlPrediction);
  
  // Confidence percentage - normal size, same line
  display.setTextSize(1);
  display.setCursor(0, 56);
  display.print("Confidence: ");
  display.print(mlConfidence * 100, 0);
  display.print("%");
  
  display.display();
}



void mqtt_callback(char* topic, byte* payload, unsigned int length) {
  Serial.print("Message from AWS: [");
  Serial.print(topic);
  Serial.print("] ");
  
  String message = "";
  for (int i = 0; i < length; i++) {
    message += (char)payload[i];
  }
  Serial.println(message);
  
  // Parse ML prediction JSON
  if (String(topic) == subscribe_topic) {
    StaticJsonDocument<256> doc;
    DeserializationError error = deserializeJson(doc, message);
    
    if (!error) {
      mlPrediction = doc["prediction"].as<String>();
      mlConfidence = doc["confidence"].as<float>();
      
      Serial.print("✓ AWS ML Prediction: ");
      Serial.print(mlPrediction);
      Serial.print(" (");
      Serial.print(mlConfidence * 100, 1);
      Serial.println("%)");
      
      // Update OLED immediately
      updateDisplay();
    } else {
      Serial.print("JSON parse error: ");
      Serial.println(error.c_str());
    }
  }
}

void connect_aws_iot() {
  while (!mqtt_client.connected()) {
    Serial.print("Connecting to AWS IoT...");
    
    if (mqtt_client.connect(client_id)) {
      Serial.println(" connected!");
      mqtt_client.subscribe(subscribe_topic);
      Serial.print("Subscribed to: ");
      Serial.println(subscribe_topic);
    } else {
      Serial.print(" failed, rc=");
      Serial.print(mqtt_client.state());
      Serial.println(" retrying in 5s");
      delay(5000);
    }
  }
}

void setup() {
  Serial.begin(115200);
  delay(2000);
  
  Serial.println("\n========================================");
  Serial.println("AWS IoT Air Quality + ML Predictions");
  Serial.println("========================================\n");
  
  // Initialize I2C
  Wire.begin(21, 22);
  Serial.println("✓ I2C initialized");
  
  // Initialize OLED
  if(display.begin(SSD1306_SWITCHCAPVCC, 0x3C)) {
    Serial.println("✓ OLED ready");
    oledFound = true;
    display.clearDisplay();
    display.setTextSize(1);
    display.setTextColor(SSD1306_WHITE);
    display.setCursor(0, 0);
    display.println("AWS IoT + ML");
    display.println("Connecting...");
    display.display();
  } else {
    Serial.println("⚠ OLED not found");
  }
  
  // Initialize DHT22
  pinMode(DHTPIN, INPUT_PULLUP);
  dht.begin();
  delay(2000);
  Serial.println("✓ DHT22 initialized");
  
  // Initialize MQ sensor
  pinMode(MQ_PIN, INPUT);
  Serial.println("✓ MQ sensor initialized");
  
  // Connect WiFi
  setup_wifi();
  
  // Configure AWS IoT
  wifi_client.setCACert(root_ca);
  wifi_client.setCertificate(device_cert);
  wifi_client.setPrivateKey(private_key);
  
  mqtt_client.setServer(aws_iot_endpoint, aws_iot_port);
  mqtt_client.setCallback(mqtt_callback);
  mqtt_client.setBufferSize(512);
  
  Serial.println("✓ AWS IoT configured");
  
  // Connect to AWS IoT
  connect_aws_iot();
  
  if (oledFound) {
    display.clearDisplay();
    display.setCursor(0, 0);
    display.println("AWS IoT + ML");
    display.println("Connected!");
    display.display();
    delay(2000);
  }
  
  Serial.println("\n========================================");
  Serial.println("Setup Complete - Publishing & Receiving");
  Serial.println("========================================\n");
}

void loop() {
  // Reconnect if needed
  if (!mqtt_client.connected()) {
    connect_aws_iot();
  }
  mqtt_client.loop();
  
  // Publish every 10 seconds
  if (millis() - lastPublish >= publishInterval) {
    lastPublish = millis();
    
    // Read sensors
    humidity = dht.readHumidity();
    temperature = dht.readTemperature();
    airQuality = analogRead(MQ_PIN);
    
    // Check DHT reading
    if (isnan(humidity) || isnan(temperature)) {
      Serial.println("⚠ DHT read failed");
      return;
    }
    
    // Create JSON payload
    StaticJsonDocument<256> doc;
    doc["device_id"] = client_id;
    doc["timestamp"] = millis();
    doc["temperature"] = temperature;
    doc["humidity"] = humidity;
    doc["air_quality"] = airQuality;
    doc["voltage"] = (airQuality * 3300) / 4095;
    
    char payload[256];
    serializeJson(doc, payload);
    
    // Publish to AWS
    if (mqtt_client.publish(publish_topic, payload)) {
      Serial.println("✓ Published to AWS IoT");
      Serial.println(payload);
    } else {
      Serial.println("✗ Publish failed");
    }
    
    // Update display with current data
    updateDisplay();
  }
}