package com.tradealdo.ai

import android.os.Bundle
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.*
import androidx.compose.runtime.*
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp

private val BG = Color(0xFF090B14)
private val PANEL = Color(0xFF171C2D)
private val PURPLE = Color(0xFF9B7BFF)
private val GREEN = Color(0xFF35D39A)
private val MUTED = Color(0xFF9AA3B8)

class MainActivity : ComponentActivity() {
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        setContent {
            TradeAldoApp()
        }
    }
}

@Composable
fun TradeAldoApp() {
    var broker by remember { mutableStateOf("Quotex") }
    var pair by remember { mutableStateOf("AUDCHF_otc") }
    var showInfo by remember { mutableStateOf(false) }

    MaterialTheme(
        colorScheme = darkColorScheme(
            background = BG,
            surface = PANEL,
            primary = PURPLE
        )
    ) {
        Surface(
            modifier = Modifier.fillMaxSize(),
            color = BG
        ) {
            LazyColumn(
                modifier = Modifier.padding(18.dp),
                verticalArrangement = Arrangement.spacedBy(15.dp)
            ) {
                item {
                    Text(
                        "TRADE ALDO AI",
                        color = Color.White,
                        fontSize = 27.sp,
                        fontWeight = FontWeight.Black
                    )
                    Text(
                        "PREMIUM AI SIGNAL CENTER",
                        color = PURPLE,
                        fontSize = 12.sp,
                        fontWeight = FontWeight.Bold
                    )
                    Text(
                        "OTC MARKET • M1 TIMEFRAME",
                        color = MUTED,
                        fontSize = 10.sp
                    )
                }

                item {
                    PanelCard {
                        Text("SELECT BROKER", color = MUTED)
                        Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                            FilterChip(
                                selected = broker == "Quotex",
                                onClick = { broker = "Quotex" },
                                label = { Text("Quotex") }
                            )
                            FilterChip(
                                selected = broker == "Pocket Option",
                                onClick = { broker = "Pocket Option" },
                                label = { Text("Pocket Option") }
                            )
                        }
                    }
                }

                item {
                    PanelCard {
                        Text("SELECT OTC MARKET", color = MUTED)
                        Text(
                            pair,
                            color = Color.White,
                            fontSize = 23.sp,
                            fontWeight = FontWeight.Bold
                        )

                        listOf(
                            "AUDCHF_otc",
                            "USDBDT_otc",
                            "EURUSD_otc",
                            "GBPUSD_otc",
                            "USDJPY_otc"
                        ).forEach { symbol ->
                            FilterChip(
                                selected = pair == symbol,
                                onClick = { pair = symbol },
                                label = { Text(symbol) }
                            )
                        }
                    }
                }

                item {
                    PanelCard {
                        Text(
                            "LIVE AI SIGNAL",
                            color = MUTED,
                            fontWeight = FontWeight.Bold
                        )

                        Spacer(Modifier.height(15.dp))

                        Text(
                            "WAIT",
                            color = Color(0xFFFFC66D),
                            fontSize = 48.sp,
                            fontWeight = FontWeight.Black
                        )

                        Text(
                            "Waiting for verified live market data",
                            color = MUTED,
                            fontSize = 12.sp
                        )

                        HorizontalDivider(
                            modifier = Modifier.padding(vertical = 15.dp),
                            color = Color.DarkGray
                        )

                        Row(
                            modifier = Modifier.fillMaxWidth(),
                            horizontalArrangement = Arrangement.SpaceBetween
                        ) {
                            Metric("CONFIDENCE", "--")
                            Metric("CANDLES", "0 / 8")
                            Metric("TIMEFRAME", "M1")
                        }
                    }
                }

                item {
                    PanelCard {
                        Text(
                            "AI ANALYSIS ENGINE",
                            color = Color.White,
                            fontWeight = FontWeight.Bold
                        )

                        Spacer(Modifier.height(12.dp))

                        listOf(
                            "RSI ANALYSIS",
                            "EMA TREND",
                            "MACD SIGNAL",
                            "MFI ANALYSIS",
                            "CANDLE PATTERN",
                            "100+ SENSOR CONSENSUS"
                        ).forEach {
                            Row(
                                modifier = Modifier
                                    .fillMaxWidth()
                                    .padding(vertical = 7.dp),
                                horizontalArrangement =
                                    Arrangement.SpaceBetween
                            ) {
                                Text(it, color = MUTED, fontSize = 11.sp)
                                Text(
                                    "WAITING",
                                    color = PURPLE,
                                    fontSize = 10.sp
                                )
                            }
                        }
                    }
                }

                item {
                    PanelCard {
                        Text(
                            "SIGNAL HISTORY",
                            color = Color.White,
                            fontWeight = FontWeight.Bold
                        )
                        Spacer(Modifier.height(8.dp))
                        Text(
                            "No verified signals yet.",
                            color = MUTED
                        )
                    }
                }

                item {
                    Button(
                        onClick = { showInfo = true },
                        modifier = Modifier.fillMaxWidth()
                    ) {
                        Text("CONNECTION STATUS")
                    }

                    Text(
                        "SIGNAL ONLY • NO AUTO TRADING",
                        color = MUTED,
                        fontSize = 10.sp
                    )
                }
            }
        }
    }

    if (showInfo) {
        AlertDialog(
            onDismissRequest = { showInfo = false },
            title = { Text("Market Connection") },
            text = {
                Text(
                    "Live market data is not connected yet. " +
                    "The app will show WAIT until verified data is available."
                )
            },
            confirmButton = {
                TextButton(onClick = { showInfo = false }) {
                    Text("OK")
                }
            }
        )
    }
}

@Composable
fun PanelCard(content: @Composable ColumnScope.() -> Unit) {
    Card(
        modifier = Modifier.fillMaxWidth(),
        shape = RoundedCornerShape(18.dp),
        colors = CardDefaults.cardColors(
            containerColor = PANEL
        )
    ) {
        Column(
            modifier = Modifier.padding(16.dp),
            content = content
        )
    }
}

@Composable
fun Metric(label: String, value: String) {
    Column {
        Text(label, color = MUTED, fontSize = 9.sp)
        Text(
            value,
            color = GREEN,
            fontWeight = FontWeight.Bold,
            fontSize = 15.sp
        )
    }
}
