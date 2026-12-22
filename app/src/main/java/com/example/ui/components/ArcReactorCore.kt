package com.example.ui.components

import androidx.compose.animation.animateColorAsState
import androidx.compose.animation.core.FastOutSlowInEasing
import androidx.compose.animation.core.LinearEasing
import androidx.compose.animation.core.RepeatMode
import androidx.compose.animation.core.animateFloat
import androidx.compose.animation.core.animateFloatAsState
import androidx.compose.animation.core.infiniteRepeatable
import androidx.compose.animation.core.rememberInfiniteTransition
import androidx.compose.animation.core.tween
import androidx.compose.foundation.Canvas
import androidx.compose.foundation.clickable
import androidx.compose.foundation.interaction.MutableInteractionSource
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.size
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.remember
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.geometry.Size
import androidx.compose.ui.graphics.Brush
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.graphics.Path
import androidx.compose.ui.graphics.StrokeCap
import androidx.compose.ui.graphics.drawscope.Stroke
import androidx.compose.ui.graphics.drawscope.rotate
import androidx.compose.ui.semantics.contentDescription
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.unit.Dp
import androidx.compose.ui.unit.dp
import com.example.ui.CoreVisualState
import com.example.ui.theme.ArcAzure
import com.example.ui.theme.ArcCyan
import com.example.ui.theme.ArcCyanGlow
import com.example.ui.theme.ArcDeepBlue
import com.example.ui.theme.StarkAmber
import com.example.ui.theme.VoidBlack
import kotlin.math.PI
import kotlin.math.cos
import kotlin.math.sin

@Composable
fun ArcReactorCore(
    coreState: CoreVisualState,
    rmsLevel: Float,
    enhancedGlow: Boolean,
    contentDescriptionText: String,
    size: Dp = 220.dp,
    powerLevel: Float = 1f,
    onClick: (() -> Unit)? = null,
    modifier: Modifier = Modifier
) {
    val infiniteTransition = rememberInfiniteTransition(label = "arc_reactor")

    val slowRotation by infiniteTransition.animateFloat(
        initialValue = 0f,
        targetValue = 360f,
        animationSpec = infiniteRepeatable(
            animation = tween(
                durationMillis = when (coreState) {
                    CoreVisualState.PROCESSING -> 3800
                    CoreVisualState.LISTENING -> 8500
                    CoreVisualState.SPEAKING -> 10000
                    CoreVisualState.IDLE -> 18000
                },
                easing = LinearEasing
            ),
            repeatMode = RepeatMode.Restart
        ),
        label = "slow_rot"
    )

    val reverseRotation by infiniteTransition.animateFloat(
        initialValue = 360f,
        targetValue = 0f,
        animationSpec = infiniteRepeatable(
            animation = tween(
                durationMillis = when (coreState) {
                    CoreVisualState.PROCESSING -> 2900
                    CoreVisualState.LISTENING -> 6200
                    CoreVisualState.SPEAKING -> 7600
                    CoreVisualState.IDLE -> 13000
                },
                easing = LinearEasing
            ),
            repeatMode = RepeatMode.Restart
        ),
        label = "rev_rot"
    )

    val breathe by infiniteTransition.animateFloat(
        initialValue = 0.88f,
        targetValue = 1.0f,
        animationSpec = infiniteRepeatable(
            animation = tween(
                durationMillis = when (coreState) {
                    CoreVisualState.LISTENING -> 750
                    CoreVisualState.SPEAKING -> 650
                    CoreVisualState.PROCESSING -> 520
                    CoreVisualState.IDLE -> 2200
                },
                easing = FastOutSlowInEasing
            ),
            repeatMode = RepeatMode.Reverse
        ),
        label = "breathe"
    )

    val wavePhase by infiniteTransition.animateFloat(
        initialValue = 0f,
        targetValue = (2f * PI).toFloat(),
        animationSpec = infiniteRepeatable(
            animation = tween(durationMillis = 1200, easing = LinearEasing),
            repeatMode = RepeatMode.Restart
        ),
        label = "wave_phase"
    )

    val smoothRms by animateFloatAsState(
        targetValue = when (coreState) {
            CoreVisualState.LISTENING -> rmsLevel.coerceIn(0.12f, 1f)
            CoreVisualState.SPEAKING -> 0.42f * breathe
            CoreVisualState.PROCESSING -> 0.25f
            CoreVisualState.IDLE -> 0.04f
        },
        animationSpec = tween(durationMillis = 90),
        label = "smooth_rms"
    )

    val primaryGlow by animateColorAsState(
        targetValue = when (coreState) {
            CoreVisualState.IDLE -> ArcCyan
            CoreVisualState.LISTENING -> ArcCyanGlow
            CoreVisualState.PROCESSING -> StarkAmber
            CoreVisualState.SPEAKING -> ArcAzure
        },
        animationSpec = tween(350),
        label = "primary_glow"
    )

    val secondaryRing by animateColorAsState(
        targetValue = when (coreState) {
            CoreVisualState.IDLE -> ArcAzure
            CoreVisualState.LISTENING -> ArcCyan
            CoreVisualState.PROCESSING -> ArcCyan
            CoreVisualState.SPEAKING -> ArcCyanGlow
        },
        animationSpec = tween(350),
        label = "secondary_ring"
    )

    val tickCoords = remember {
        FloatArray(60 * 2) { idx ->
            val i = idx / 2
            val rad = i * (2.0 * PI / 60.0)
            if (idx % 2 == 0) cos(rad).toFloat() else sin(rad).toFloat()
        }
    }
    val barAngles = remember {
        DoubleArray(48) { i -> i * (2.0 * PI / 48.0) }
    }
    val barCoords = remember {
        FloatArray(48 * 2) { idx ->
            val angle = barAngles[idx / 2]
            if (idx % 2 == 0) cos(angle).toFloat() else sin(angle).toFloat()
        }
    }
    val outerTrianglePath = remember { Path() }
    val innerTrianglePath = remember { Path() }
    val triangleAngles = remember {
        FloatArray(3 * 2) { idx ->
            val i = idx / 2
            val a = (i * 120.0 - 90.0) * (PI / 180.0)
            if (idx % 2 == 0) cos(a).toFloat() else sin(a).toFloat()
        }
    }
    val innerTriangleAngles = remember {
        FloatArray(3 * 2) { idx ->
            val i = idx / 2
            val a = (i * 120.0 + 90.0) * (PI / 180.0)
            if (idx % 2 == 0) cos(a).toFloat() else sin(a).toFloat()
        }
    }

    val clickableModifier = if (onClick != null) {
        modifier
            .size(size)
            .semantics { contentDescription = contentDescriptionText }
            .clickable(
                interactionSource = remember { MutableInteractionSource() },
                indication = null,
                onClick = onClick
            )
    } else {
        modifier
            .size(size)
            .semantics { contentDescription = contentDescriptionText }
    }

    Box(
        contentAlignment = Alignment.Center,
        modifier = clickableModifier
    ) {
        Canvas(modifier = Modifier.size(size)) {
            val w = this.size.width
            val h = this.size.height
            val center = Offset(w / 2f, h / 2f)
            val safePower = powerLevel.coerceIn(0.05f, 1f)
            val maxRadius = (minOf(w, h) / 2f) * safePower
            val pulseScale = if (coreState == CoreVisualState.LISTENING) {
                0.95f + smoothRms * 0.14f
            } else {
                0.96f + (breathe - 0.88f) * 0.35f
            }

            // 1. Deep Ambient Radial Halo
            if (enhancedGlow) {
                val haloRadius = maxRadius * 1.05f
                drawCircle(
                    brush = Brush.radialGradient(
                        colors = listOf(
                            primaryGlow.copy(alpha = (0.34f + smoothRms * 0.25f) * safePower),
                            secondaryRing.copy(alpha = 0.14f * safePower),
                            ArcDeepBlue.copy(alpha = 0.05f * safePower),
                            Color.Transparent
                        ),
                        center = center,
                        radius = haloRadius
                    ),
                    radius = haloRadius,
                    center = center
                )
            }

            // 2. Outer calibrated tick ring (rotated as a transform instead of 60 trig calls/frame)
            val outerTickRadius = maxRadius * 0.90f
            val majorInnerR = outerTickRadius - maxRadius * 0.075f
            val minorInnerR = outerTickRadius - maxRadius * 0.036f
            val majorColor = primaryGlow.copy(alpha = 0.78f)
            val minorColor = secondaryRing.copy(alpha = 0.32f)
            val majorStroke = maxRadius * 0.016f
            val minorStroke = maxRadius * 0.008f
            rotate(degrees = slowRotation * 0.12f, pivot = center) {
                for (i in 0 until 60) {
                    val cx = tickCoords[i * 2]
                    val sy = tickCoords[i * 2 + 1]
                    val isMajor = i % 5 == 0
                    val innerR = if (isMajor) majorInnerR else minorInnerR
                    drawLine(
                        color = if (isMajor) majorColor else minorColor,
                        start = Offset(center.x + cx * innerR, center.y + sy * innerR),
                        end = Offset(center.x + cx * outerTickRadius, center.y + sy * outerTickRadius),
                        strokeWidth = if (isMajor) majorStroke else minorStroke,
                        cap = StrokeCap.Round
                    )
                }
            }

            // 3. Outer thin orbital ring
            drawCircle(
                color = primaryGlow.copy(alpha = 0.22f),
                radius = maxRadius * 0.79f,
                center = center,
                style = Stroke(width = maxRadius * 0.010f)
            )

            // 4. Dynamic audio-reactive radial equalizer halo
            if (coreState != CoreVisualState.IDLE || smoothRms > 0.06f) {
                val baseR = maxRadius * 0.72f
                val barStroke = maxRadius * 0.018f
                for (i in 0 until 48) {
                    val angle = barAngles[i]
                    val cx = barCoords[i * 2]
                    val sy = barCoords[i * 2 + 1]
                    val harmonic = when (coreState) {
                        CoreVisualState.LISTENING ->
                            ((sin(angle * 4 + wavePhase) + 1.0) * 0.5).toFloat() * 0.65f +
                                ((cos(angle * 7 - wavePhase * 1.4f) + 1.0) * 0.5).toFloat() * 0.35f
                        CoreVisualState.SPEAKING ->
                            ((sin(angle * 3 + wavePhase) + 1.0) * 0.5).toFloat()
                        CoreVisualState.PROCESSING ->
                            ((sin(angle * 2 + wavePhase * 2f) + 1.0) * 0.5).toFloat()
                        CoreVisualState.IDLE -> 0.1f
                    }
                    val endR = baseR + maxRadius * (0.025f + smoothRms * 0.15f * harmonic)
                    drawLine(
                        color = primaryGlow.copy(alpha = 0.38f + 0.52f * harmonic),
                        start = Offset(center.x + cx * baseR, center.y + sy * baseR),
                        end = Offset(center.x + cx * endR, center.y + sy * endR),
                        strokeWidth = barStroke,
                        cap = StrokeCap.Round
                    )
                }
            }

            // 5. Rotating segmented primary arcs
            val arcRadius1 = maxRadius * 0.66f
            val arcStroke1 = Stroke(width = maxRadius * 0.048f, cap = StrokeCap.Butt)
            val topLeft1 = Offset(center.x - arcRadius1, center.y - arcRadius1)
            val arcSize1 = Size(arcRadius1 * 2f, arcRadius1 * 2f)
            val arcColor1 = primaryGlow.copy(alpha = 0.86f)
            rotate(degrees = slowRotation, pivot = center) {
                for (i in 0 until 3) {
                    drawArc(
                        color = arcColor1,
                        startAngle = i * 120f + 12f,
                        sweepAngle = 78f,
                        useCenter = false,
                        topLeft = topLeft1,
                        size = arcSize1,
                        style = arcStroke1
                    )
                }
            }

            // 6. Counter-rotating inner technical brackets
            val arcRadius2 = maxRadius * 0.54f
            val arcStroke2 = Stroke(width = maxRadius * 0.026f, cap = StrokeCap.Round)
            val topLeft2 = Offset(center.x - arcRadius2, center.y - arcRadius2)
            val arcSize2 = Size(arcRadius2 * 2f, arcRadius2 * 2f)
            val bracketBright = secondaryRing.copy(alpha = 0.9f)
            val bracketDim = secondaryRing.copy(alpha = 0.42f)
            rotate(degrees = reverseRotation, pivot = center) {
                for (i in 0 until 6) {
                    drawArc(
                        color = if (i % 2 == 0) bracketBright else bracketDim,
                        startAngle = i * 60f + 8f,
                        sweepAngle = 32f,
                        useCenter = false,
                        topLeft = topLeft2,
                        size = arcSize2,
                        style = arcStroke2
                    )
                }
            }

            // 7. Dark inner reactor housing
            val housingR = maxRadius * 0.46f
            drawCircle(
                brush = Brush.radialGradient(
                    colors = listOf(
                        primaryGlow.copy(alpha = 0.40f * pulseScale),
                        ArcDeepBlue.copy(alpha = 0.55f),
                        VoidBlack.copy(alpha = 0.94f)
                    ),
                    center = center,
                    radius = housingR
                ),
                radius = housingR,
                center = center
            )

            // 8. Glowing geometric triangular core ring (reusing remembered Path objects)
            rotate(degrees = slowRotation * 0.35f, pivot = center) {
                val triR = maxRadius * 0.36f * pulseScale
                outerTrianglePath.reset()
                for (i in 0 until 3) {
                    val px = center.x + triangleAngles[i * 2] * triR
                    val py = center.y + triangleAngles[i * 2 + 1] * triR
                    if (i == 0) outerTrianglePath.moveTo(px, py) else outerTrianglePath.lineTo(px, py)
                }
                outerTrianglePath.close()
                drawPath(
                    path = outerTrianglePath,
                    color = primaryGlow.copy(alpha = 0.92f),
                    style = Stroke(width = maxRadius * 0.022f, cap = StrokeCap.Round)
                )

                val innerTriR = triR * 0.62f
                innerTrianglePath.reset()
                for (i in 0 until 3) {
                    val px = center.x + innerTriangleAngles[i * 2] * innerTriR
                    val py = center.y + innerTriangleAngles[i * 2 + 1] * innerTriR
                    if (i == 0) innerTrianglePath.moveTo(px, py) else innerTrianglePath.lineTo(px, py)
                }
                innerTrianglePath.close()
                drawPath(
                    path = innerTrianglePath,
                    color = Color.White.copy(alpha = 0.55f),
                    style = Stroke(width = maxRadius * 0.012f, cap = StrokeCap.Round)
                )
            }

            // 9. Radiant center energy nucleus
            val nucleusR = maxRadius * 0.22f * pulseScale
            val haloNucleusR = nucleusR * 1.5f
            drawCircle(
                brush = Brush.radialGradient(
                    colors = listOf(
                        Color.White.copy(alpha = 0.95f),
                        primaryGlow.copy(alpha = 0.88f),
                        secondaryRing.copy(alpha = 0.30f),
                        Color.Transparent
                    ),
                    center = center,
                    radius = haloNucleusR
                ),
                radius = haloNucleusR,
                center = center
            )

            drawCircle(
                color = Color.White.copy(alpha = 0.92f),
                radius = nucleusR * 0.42f,
                center = center
            )
        }
    }
}

