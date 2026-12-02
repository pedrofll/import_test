<?php
/**
 * Plugin Name: Ficha de producto: características (Smart-GSM)
 * Description: Muestra en la ficha de producto las características técnicas guardadas en la descripción de su subcategoría.
 */
if (!defined('ABSPATH')) { exit; }

/** Subcategoría del producto con mejor ficha (la descripción más larga). */
function odm_ficha_descripcion($product_id) {
    $terms = get_the_terms($product_id, 'product_cat');
    if (!is_array($terms)) { return ''; }
    $mejor = '';
    foreach ($terms as $t) {
        if ((int) $t->parent === 0) { continue; }
        $d = trim((string) $t->description);
        if ($d !== '' && strlen($d) > strlen($mejor)) { $mejor = $d; }
    }
    return $mejor;
}

/** Repara texto guardado con la codificación rota (UTF-8 leído como latin-1). */
function odm_ficha_arreglar($t) {
    $t = (string) $t;
    if (!preg_match('/[\x{00C2}\x{00C3}]/u', $t) || preg_match('/[^\x{0000}-\x{00FF}]/u', $t)) { return $t; }
    $b = mb_convert_encoding($t, 'ISO-8859-1', 'UTF-8');
    return ($b !== false && mb_check_encoding($b, 'UTF-8')) ? $b : $t;
}

/** Convierte la descripción (<b>Sección</b> + <strong>Campo:</strong> valor) en [[sección, [[campo, valor], ...]], ...]. */
function odm_ficha_parsear($desc) {
    $desc = implode("\n", array_map("odm_ficha_arreglar", preg_split("/\r?\n/", html_entity_decode((string) $desc))));
    $secciones = array();
    $actual = null;
    foreach (preg_split('/\r?\n/', (string) $desc) as $linea) {
        $linea = trim($linea);
        if ($linea === '') { continue; }
        if (preg_match('#^<b>(.*?)</b>$#i', $linea, $m)) {
            if ($actual !== null && !empty($actual[1])) { $secciones[] = $actual; }
            $actual = array(trim(wp_strip_all_tags(html_entity_decode($m[1]))), array());
        } elseif (preg_match('#^<strong>(.*?)</strong>\s*(.*)$#i', $linea, $m)) {
            if ($actual === null) { $actual = array('Ficha técnica', array()); }
            $campo = rtrim(trim(wp_strip_all_tags(html_entity_decode($m[1]))), ':');
            $valor = trim(wp_strip_all_tags(html_entity_decode($m[2])));
            if ($campo !== '' && $valor !== '') { $actual[1][] = array($campo, $valor); }
        } else {
            // Texto suelto (formato antiguo: "Ficha técnica" como título)
            if ($actual !== null && !empty($actual[1])) { $secciones[] = $actual; }
            $actual = array(trim(wp_strip_all_tags(html_entity_decode($linea))), array());
        }
    }
    if ($actual !== null && !empty($actual[1])) { $secciones[] = $actual; }
    // Sin bandas: se omiten la sección Redes y los campos 2G/3G/4G/5G/SIM de fichas antiguas.
    $limpias = array();
    foreach ($secciones as $s) {
        if (strtolower($s[0]) === 'redes') { continue; }
        $filas = array();
        foreach ($s[1] as $fv) { if (!preg_match('/^(2G|3G|4G|5G|SIM)\\b/i', $fv[0])) { $filas[] = $fv; } }
        if ($filas) { $limpias[] = array($s[0], $filas); }
    }
    return $limpias;
}

function odm_ficha_html($product_id) {
    $secciones = odm_ficha_parsear(odm_ficha_descripcion($product_id));
    if (!$secciones) { return ''; }
    $o  = '<style>.omv-specs{margin-top:28px}.omv-specs h3{display:block;width:100%;font-size:1.05rem;margin:22px 0 8px}.omv-specs h3:first-child{margin-top:0}.omv-specs .omv-facts{margin:0}.omv-specs .omv-facts dd{overflow-wrap:anywhere}</style>';
    $o .= '<div class="omv-specs">';
    foreach ($secciones as $s) {
        $o .= '<h3>' . esc_html($s[0]) . '</h3><dl class="omv-facts">';
        foreach ($s[1] as $f) {
            $o .= '<dt>' . esc_html($f[0]) . '</dt><dd>' . esc_html($f[1]) . '</dd>';
        }
        $o .= '</dl>';
    }
    return $o . '</div>';
}

/** Añade las características justo debajo del botón de compra (tras la nota "Al pulsar irás a la tienda") de la ficha [omv_single]. */
add_filter('do_shortcode_tag', function ($output, $tag) {
    if ($tag !== 'omv_single' || !function_exists('wc_get_product')) { return $output; }
    $id = (int) get_queried_object_id();
    if (!$id || get_post_type($id) !== 'product') { return $output; }
    $bloque = odm_ficha_html($id);
    if ($bloque === '') { return $output; }
    $n = strpos($output, '<p class="omv-note">');
    if ($n !== false) {
        $fin = strpos($output, '</p>', $n);
        if ($fin !== false) { $fin += 4; return substr($output, 0, $fin) . $bloque . substr($output, $fin); }
    }
    $pos = strpos($output, '<section class="omv-section">');
    if ($pos !== false) { return substr($output, 0, $pos) . $bloque . substr($output, $pos); }
    $pos = strrpos($output, '</div>');
    return $pos !== false ? substr($output, 0, $pos) . $bloque . substr($output, $pos) : $output . $bloque;
}, 10, 2);
