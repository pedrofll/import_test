<?php
/**
 * Plugin Name: Origen de importación (productos)
 * Description: Lista de productos: columnas Origen, Tienda, Enlace de compra, Precio original y Precio oferta, con filtros por origen y por tienda.
 */
if (!defined('ABSPATH')) { exit; }

function odm_origenes() {
    return array(
        'tradin'   => array('Tradin',    'tradingshenzhen'),
        'compras'  => array('Compras',   'comprasmart'),
        'tel_china'=> array('Tel_china', 'Telegram_Chinabay'),
        'china'    => array('China',     'chinabay.es'),
        'phone'    => array('Phone House','phonehouse'),
        'samsung'  => array('Samsung',   'samsung.com'),
        'aliexpress'=> array('AliExpress API', 'AliExpress API'),
    );
}

function odm_etiqueta_origen($valor) {
    if ($valor === '') { return '—'; }
    $encontrados = array();
    foreach (odm_origenes() as $o) {
        if (stripos($valor, $o[1]) !== false && !in_array($o[0], $encontrados, true)) {
            $encontrados[] = $o[0];
        }
    }
    return $encontrados ? implode(' + ', $encontrados) : $valor;
}

function odm_ofertas_tiendas($post_id) {
    $raw = get_post_meta($post_id, 'ofertas_tiendas', true);
    if (!is_string($raw) || $raw === '') { return array(); }
    $data = json_decode($raw, true);
    if (!is_array($data)) { return array(); }
    $validas = array();
    foreach ($data as $item) {
        if (is_array($item) && !empty($item['tienda'])) {
            $validas[] = $item;
        }
    }
    return $validas;
}

function odm_meta_query_tienda($st) {
    return array(
        'relation' => 'OR',
        array('key' => 'fuente', 'value' => $st, 'compare' => '='),
        array('key' => 'tiendas_ofertas', 'value' => '|' . $st . '|', 'compare' => 'LIKE'),
        array('key' => 'ofertas_tiendas', 'value' => '"tienda":"' . $st . '"', 'compare' => 'LIKE'),
    );
}

function odm_tiendas() {
    global $wpdb;
    $r = $wpdb->get_col("SELECT DISTINCT pm.meta_value FROM {$wpdb->postmeta} pm JOIN {$wpdb->posts} p ON p.ID = pm.post_id WHERE pm.meta_key = 'fuente' AND pm.meta_value <> '' AND p.post_type = 'product' AND p.post_status IN ('publish','draft','pending','private')");
    $tiendas = is_array($r) ? $r : array();
    $jsons = $wpdb->get_col("SELECT pm.meta_value FROM {$wpdb->postmeta} pm JOIN {$wpdb->posts} p ON p.ID = pm.post_id WHERE pm.meta_key = 'ofertas_tiendas' AND pm.meta_value <> '' AND p.post_type = 'product' AND p.post_status IN ('publish','draft','pending','private')");
    if (is_array($jsons)) {
        foreach ($jsons as $raw) {
            $arr = json_decode($raw, true);
            if (!is_array($arr)) { continue; }
            foreach ($arr as $o) {
                if (is_array($o) && !empty($o['tienda'])) {
                    $tiendas[] = (string) $o['tienda'];
                }
            }
        }
    }
    $tiendas = array_values(array_unique(array_filter(array_map('trim', $tiendas))));
    natcasesort($tiendas);
    return array_values($tiendas);
}

add_filter('manage_edit-product_columns', function ($cols) {
    unset($cols['featured'], $cols['sku'], $cols['product_tag'], $cols['taxonomy-product_brand'], $cols['product_brand'], $cols['is_in_stock'], $cols['price']);
    $extra = array(
        'odm_origen' => 'Origen',
        'odm_tienda' => 'Tienda',
        'odm_vista' => 'Vista del producto',
        'odm_enlace_imp' => 'Enlace importado',
        'odm_enlace' => 'Enlace de venta',
        'odm_precio_oferta' => 'Precio oferta',
        'odm_precio_orig' => 'Precio original',
    );
    $nuevo = array();
    $puesto = false;
    foreach ($cols as $k => $v) {
        $nuevo[$k] = $v;
        if ($k === 'name') { $nuevo = array_merge($nuevo, $extra); $puesto = true; }
    }
    if (!$puesto) { $nuevo = array_merge($nuevo, $extra); }
    return $nuevo;
}, 20);

add_action('manage_product_posts_custom_column', function ($col, $post_id) {
    if ($col === 'odm_vista') {
        $u = get_permalink($post_id);
        if (!$u) { echo '—'; return; }
        echo '<a href="' . esc_url($u) . '" target="_blank" rel="noopener">Ver producto</a>';
        return;
    }
    if ($col === 'odm_tienda') {
        $ofertas = odm_ofertas_tiendas($post_id);
        if (count($ofertas) > 1) {
            $nombres = array();
            $tooltip = array();
            foreach ($ofertas as $o) {
                $n = trim((string) $o['tienda']);
                if ($n !== '' && !in_array($n, $nombres, true)) { $nombres[] = $n; }
                $pr = isset($o['precio']) ? trim((string) $o['precio']) : '';
                $tooltip[] = $pr !== '' ? ($n . ': ' . $pr . ' €') : $n;
            }
            $principal = $nombres ? $nombres[0] : (string) get_post_meta($post_id, 'fuente', true);
            $otras = array_slice($nombres, 1);
            echo '<span title="' . esc_attr(implode(' | ', $tooltip)) . '">';
            echo '<strong>' . esc_html($principal !== '' ? $principal : '—') . '</strong>';
            echo ' <span class="odm-stores-count">(' . count($ofertas) . ' tiendas)</span>';
            if ($otras) {
                echo '<br><small class="odm-stores-list">' . esc_html(implode(', ', $otras)) . '</small>';
            }
            echo '</span>';
            return;
        }
        $t = (string) get_post_meta($post_id, 'fuente', true);
        echo '<strong>' . esc_html($t !== '' ? $t : '—') . '</strong>';
        return;
    }
    if ($col === 'odm_enlace') {
        $u = (string) get_post_meta($post_id, 'url_oferta', true);
        if ($u === '') { echo '—'; return; }
        $txt = preg_replace('#^https?://#', '', $u);
        if (strlen($txt) > 28) { $txt = substr($txt, 0, 27) . '…'; }
        echo '<a href="' . esc_url($u) . '" target="_blank" rel="noopener">' . esc_html($txt) . '</a>';
        $ofertas = odm_ofertas_tiendas($post_id);
        if (count($ofertas) > 1) {
            echo '<br><small class="odm-stores-list">+' . (count($ofertas) - 1) . ' ofertas en ficha</small>';
        }
        return;
    }
    if ($col === 'odm_enlace_imp') {
        $u = (string) get_post_meta($post_id, 'enlace_de_compra_importado', true);
        if ($u === '') { $u = (string) get_post_meta($post_id, 'enlace_importado', true); }
        if ($u === '') { echo '—'; return; }
        $txt = preg_replace('#^https?://(www\.)?#', '', $u);
        if (strlen($txt) > 28) { $txt = substr($txt, 0, 27) . '…'; }
        echo '<a href="' . esc_url($u) . '" target="_blank" rel="noopener" title="' . esc_attr($u) . '">' . esc_html($txt) . '</a>';
        return;
    }
    if ($col === 'odm_precio_orig' || $col === 'odm_precio_oferta') {
        $p = wc_get_product($post_id);
        if (!$p) { echo '—'; return; }
        $reg = $p->get_regular_price();
        $sale = $p->get_sale_price();
        if ($col === 'odm_precio_orig') {
            echo $reg !== '' ? wp_kses_post(wc_price($reg)) : '—';
        } else {
            $of = ($sale !== '') ? $sale : $p->get_price();
            $ofertas = odm_ofertas_tiendas($post_id);
            $pref = count($ofertas) > 1 ? 'Desde ' : '';
            echo $of !== '' ? '<strong>' . esc_html($pref) . wp_kses_post(wc_price($of)) . '</strong>' : '—';
        }
        return;
    }
    if ($col !== 'odm_origen') { return; }
    $v = (string) get_post_meta($post_id, 'importado_de', true);
    echo '<span class="odm-badge">' . esc_html(odm_etiqueta_origen($v)) . '</span>';
}, 10, 2);

add_filter('manage_edit-product_sortable_columns', function ($cols) {
    $cols['odm_origen'] = 'odm_origen';
    $cols['odm_tienda'] = 'odm_tienda';
    $cols['odm_precio_orig'] = 'odm_precio_orig';
    $cols['odm_precio_oferta'] = 'odm_precio_oferta';
    return $cols;
});

add_action('restrict_manage_posts', function ($post_type) {
    if ($post_type !== 'product') { return; }
    $sel = isset($_GET['odm_origen']) ? sanitize_key($_GET['odm_origen']) : '';
    echo '<select name="odm_origen"><option value="">Todos los orígenes</option>';
    foreach (odm_origenes() as $k => $o) {
        printf('<option value="%s"%s>%s</option>', esc_attr($k), selected($sel, $k, false), esc_html($o[0]));
    }
    printf('<option value="manual"%s>Sin importar (manual)</option>', selected($sel, 'manual', false));
    echo '</select>';
    $st = isset($_GET['odm_tienda']) ? sanitize_text_field(wp_unslash($_GET['odm_tienda'])) : '';
    echo '<select name="odm_tienda"><option value="">Todas las tiendas</option>';
    foreach (odm_tiendas() as $t) {
        printf('<option value="%s"%s>%s</option>', esc_attr($t), selected($st, $t, false), esc_html($t));
    }
    echo '</select>';
});

add_action('pre_get_posts', function ($q) {
    if (!is_admin() || !$q->is_main_query()) { return; }
    global $pagenow;
    if ($pagenow !== 'edit.php' || $q->get('post_type') !== 'product') { return; }
    $mq = (array) $q->get('meta_query');
    $sel = isset($_GET['odm_origen']) ? sanitize_key($_GET['odm_origen']) : '';
    if ($sel !== '') {
        $o = odm_origenes();
        if ($sel === 'manual') {
            $mq[] = array('relation' => 'OR',
                array('key' => 'importado_de', 'compare' => 'NOT EXISTS'),
                array('key' => 'importado_de', 'value' => '', 'compare' => '='));
        } elseif (isset($o[$sel])) {
            $mq[] = array('key' => 'importado_de', 'value' => $o[$sel][1], 'compare' => 'LIKE');
        }
    }
    $st = isset($_GET['odm_tienda']) ? sanitize_text_field(wp_unslash($_GET['odm_tienda'])) : '';
    if ($st !== '') {
        $mq[] = odm_meta_query_tienda($st);
    }
    if ($mq) { $q->set('meta_query', $mq); }
    $ob = $q->get('orderby');
    if ($ob === 'odm_origen') { $q->set('meta_key', 'importado_de'); $q->set('orderby', 'meta_value'); }
    if ($ob === 'odm_tienda') { $q->set('meta_key', 'fuente'); $q->set('orderby', 'meta_value'); }
    if ($ob === 'odm_precio_orig') { $q->set('meta_key', '_regular_price'); $q->set('orderby', 'meta_value_num'); }
    if ($ob === 'odm_precio_oferta') { $q->set('meta_key', '_price'); $q->set('orderby', 'meta_value_num'); }
});

add_action('admin_head', function () {
    global $pagenow;
    if ($pagenow !== 'edit.php' || (isset($_GET['post_type']) ? $_GET['post_type'] : '') !== 'product') { return; }
    echo '<style>
    .wp-list-table th.column-odm_origen, .wp-list-table td.column-odm_origen { width: 130px; white-space: nowrap; }
    .wp-list-table th.column-odm_tienda, .wp-list-table td.column-odm_tienda { width: 175px; white-space: normal; font-size: 14px; }
    .odm-stores-count { color: #1a3d8f; font-size: 12px; font-weight: 600; white-space: nowrap; }
    .odm-stores-list { color: #646970; font-size: 12px; line-height: 1.3; }
    .wp-list-table th.column-odm_vista, .wp-list-table td.column-odm_vista { width: 120px; white-space: nowrap; font-size: 14px; }
    .wp-list-table th.column-odm_enlace_imp, .wp-list-table td.column-odm_enlace_imp { width: 200px; white-space: nowrap; font-size: 14px; }
    .wp-list-table th.column-odm_enlace, .wp-list-table td.column-odm_enlace { width: 200px; white-space: nowrap; font-size: 14px; }
    .wp-list-table th.column-odm_precio_orig, .wp-list-table td.column-odm_precio_orig, .wp-list-table th.column-odm_precio_oferta, .wp-list-table td.column-odm_precio_oferta { width: 110px; white-space: nowrap; font-size: 14px; }
    .wp-list-table th.column-name, .wp-list-table td.column-name { width: 22%; }
    .odm-badge { display:inline-block; padding:5px 12px; border-radius:999px; background:#e8f0fe; color:#1a3d8f; font-size:14px; font-weight:600; line-height:1.2; white-space:nowrap; }
    </style>';
});


/* ---------- Borrar (a la papelera) todos los productos del filtro activo ---------- */

function odm_meta_query_filtro($sel, $st) {
    $mq = array();
    $o = odm_origenes();
    if ($sel !== '' && isset($o[$sel])) {
        $mq[] = array('key' => 'importado_de', 'value' => $o[$sel][1], 'compare' => 'LIKE');
    }
    if ($st !== '') {
        $mq[] = odm_meta_query_tienda($st);
    }
    return $mq;
}

function odm_ids_filtro($sel, $st) {
    $mq = odm_meta_query_filtro($sel, $st);
    if (!$mq) { return array(); }
    return get_posts(array(
        'post_type' => 'product',
        'post_status' => array('publish', 'draft', 'pending', 'private'),
        'fields' => 'ids',
        'posts_per_page' => -1,
        'no_found_rows' => true,
        'meta_query' => $mq,
    ));
}

add_action('restrict_manage_posts', function ($post_type) {
    if ($post_type !== 'product' || !current_user_can('delete_products')) { return; }
    $sel = isset($_GET['odm_origen']) ? sanitize_key($_GET['odm_origen']) : '';
    $st = isset($_GET['odm_tienda']) ? sanitize_text_field(wp_unslash($_GET['odm_tienda'])) : '';
    $o = odm_origenes();
    if (!isset($o[$sel])) { $sel = ''; }
    if ($sel === '' && $st === '') { return; }
    $n = count(odm_ids_filtro($sel, $st));
    if ($n < 1) { return; }
    $url = wp_nonce_url(add_query_arg(array('action' => 'odm_borrar_origen', 'odm_origen' => $sel, 'odm_tienda' => $st), admin_url('admin-post.php')), 'odm_borrar_origen');
    $texto = sprintf('Mover a la papelera los %d productos de este filtro', $n);
    $aviso = sprintf('Se moverán a la papelera %d productos (se pueden restaurar desde Papelera). ¿Continuar?', $n);
    printf('<a href="%s" class="button" style="color:#b32d2e;border-color:#b32d2e" onclick="return confirm(%s);">%s</a>', esc_url($url), esc_attr(wp_json_encode($aviso)), esc_html($texto));
}, 20);

add_action('admin_post_odm_borrar_origen', function () {
    if (!current_user_can('delete_products')) { wp_die('No tienes permiso.'); }
    check_admin_referer('odm_borrar_origen');
    $sel = isset($_GET['odm_origen']) ? sanitize_key($_GET['odm_origen']) : '';
    $st = isset($_GET['odm_tienda']) ? sanitize_text_field(wp_unslash($_GET['odm_tienda'])) : '';
    $o = odm_origenes();
    if (!isset($o[$sel])) { $sel = ''; }
    if ($sel === '' && $st === '') { wp_die('Falta el filtro.'); }
    if (function_exists('set_time_limit')) { @set_time_limit(60); }
    $ids = odm_ids_filtro($sel, $st);
    $hechos = isset($_GET['odm_hechos']) ? (int) $_GET['odm_hechos'] : 0;
    $t0 = microtime(true);
    $n = 0;
    foreach ($ids as $id) {
        if ((microtime(true) - $t0) > 15) { break; }
        if (wp_trash_post($id)) { $n++; }
    }
    $hechos += $n;
    if ($n > 0 && count($ids) > $n) {
        // Quedan más: se vuelve a llamar a sí mismo hasta terminar.
        wp_safe_redirect(add_query_arg('odm_hechos', $hechos));
        exit;
    }
    wp_safe_redirect(add_query_arg(array('post_type' => 'product', 'odm_borrados' => $hechos), admin_url('edit.php')));
    exit;
});

add_action('admin_notices', function () {
    if (!isset($_GET['odm_borrados'])) { return; }
    printf('<div class="notice notice-success is-dismissible"><p>%d productos movidos a la papelera.</p></div>', (int) $_GET['odm_borrados']);
});
